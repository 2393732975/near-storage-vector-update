#pragma once

#include <charconv>
#include <cstdint>
#include <fstream>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace ghnsw {

inline constexpr char kPlacementLayoutKey[] = "placement/layout_identity";

struct PhysicalLocation {
  uint32_t group_id = 0;
  uint32_t shard_id = 0;
  uint64_t chunk_id = 0;
  uint64_t placement_epoch = 0;

  bool operator==(const PhysicalLocation& other) const {
    return group_id == other.group_id && shard_id == other.shard_id &&
        chunk_id == other.chunk_id && placement_epoch == other.placement_epoch;
  }
};

// An immutable base index assignment. Both directions are indexed so the
// coordinator can route one ID and the importer/checker can visit one object.
class PlacementLayout {
 public:
  using BaseChunks = std::vector<std::vector<uint64_t>>;

  static std::shared_ptr<const PlacementLayout> Load(
      const std::string& path,
      uint32_t owners,
      uint64_t points_per_object,
      std::optional<uint64_t> expected_base_count = std::nullopt) {
    if (owners == 0 || points_per_object == 0) {
      throw std::invalid_argument("layout requires positive owners and points per object");
    }
    std::ifstream input(path);
    if (!input) throw std::runtime_error("cannot open placement layout " + path);
    auto layout = std::shared_ptr<PlacementLayout>(
        new PlacementLayout(owners, points_per_object));
    std::vector<std::map<uint32_t, std::vector<uint64_t>>> chunks(owners);
    std::string line;
    uint64_t hash = 14695981039346656037ULL;
    // Versioned FNV-1a over little-endian fields. Row position is the global ID.
    HashField(1, 1, &hash);
    HashField(owners, 4, &hash);
    HashField(points_per_object, 8, &hash);
    while (std::getline(input, line)) {
      if (!line.empty() && line.back() == '\r') line.pop_back();
      uint64_t id = 0;
      Address address{};
      const char* cursor = line.data();
      const char* end = cursor + line.size();
      if (!ReadField(&cursor, end, &id, true) ||
          !ReadField(&cursor, end, &address.owner, true) ||
          !ReadField(&cursor, end, &address.chunk, false) ||
          id != layout->base_count() || address.owner >= owners ||
          (expected_base_count && id >= *expected_base_count)) {
        throw std::runtime_error(
            "invalid placement layout row " + std::to_string(layout->base_count() + 1)
            + " in " + path);
      }
      auto& ids = chunks[address.owner][address.chunk];
      if (ids.size() >= points_per_object) {
        throw std::runtime_error("placement object exceeds its point capacity in " + path);
      }
      ids.push_back(id);
      layout->addresses_.push_back(address);
      HashField(address.owner, 4, &hash);
      HashField(address.chunk, 4, &hash);
    }
    if (!input.eof() || input.bad() || layout->base_count() == 0 ||
        (expected_base_count && layout->base_count() != *expected_base_count)) {
      throw std::runtime_error("placement layout has invalid or unexpected row count: " + path);
    }
    for (uint32_t owner = 0; owner < owners; ++owner) {
      auto& owner_chunks = layout->base_chunks_[owner];
      owner_chunks.reserve(chunks[owner].size());
      for (auto& [chunk, ids] : chunks[owner]) {
        if (chunk != owner_chunks.size()) {
          throw std::runtime_error("non-contiguous placement chunks for owner "
                                   + std::to_string(owner) + " in " + path);
        }
        owner_chunks.push_back(std::move(ids));
      }
    }
    layout->identity_ = "fnv1a64:";
    constexpr char hexadecimal[] = "0123456789abcdef";
    for (int shift = 60; shift >= 0; shift -= 4) {
      layout->identity_.push_back(hexadecimal[(hash >> shift) & 0xf]);
    }
    return layout;
  }

  uint64_t base_count() const { return addresses_.size(); }
  const BaseChunks& base_chunks(uint32_t owner) const { return base_chunks_.at(owner); }
  const std::string& identity() const { return identity_; }

 private:
  friend class PlacementResolver;

  struct Address {
    uint32_t owner;
    uint32_t chunk;
  };

  PlacementLayout(uint32_t owners, uint64_t points_per_object)
      : base_chunks_(owners), points_per_object_(points_per_object) {}

  template <typename Integer>
  static bool ReadField(const char** cursor, const char* end, Integer* value, bool tab) {
    const auto [next, error] = std::from_chars(*cursor, end, *value);
    if (error != std::errc{}) return false;
    if (tab && next != end && *next == '\t') {
      *cursor = next + 1;
      return true;
    }
    return !tab && next == end;
  }

  static void HashField(uint64_t value, unsigned bytes, uint64_t* hash) {
    for (unsigned i = 0; i < bytes; ++i) {
      *hash ^= value & 0xff;
      *hash *= 1099511628211ULL;
      value >>= 8;
    }
  }

  std::vector<Address> addresses_;
  std::vector<BaseChunks> base_chunks_;
  uint64_t points_per_object_;
  std::string identity_;
};

class PlacementResolver {
 public:
  PlacementResolver(
      uint32_t shard_count,
      uint64_t points_per_object,
      uint64_t placement_epoch = 0,
      std::shared_ptr<const PlacementLayout> layout = {})
      : shard_count_(shard_count),
        points_per_object_(points_per_object),
        placement_epoch_(placement_epoch),
        layout_(std::move(layout)) {
    if (shard_count_ == 0 || points_per_object_ == 0) {
      throw std::invalid_argument(
          "shard_count and points_per_object must be positive");
    }
    if (layout_ && (layout_->base_chunks_.size() != shard_count_ ||
                    layout_->points_per_object_ != points_per_object_)) {
      throw std::invalid_argument("placement layout differs from resolver configuration");
    }
  }

  PhysicalLocation Resolve(uint64_t global_id) const {
    const uint32_t shard_id = static_cast<uint32_t>(global_id % shard_count_);
    if (layout_) {
      if (global_id < layout_->base_count()) {
        const auto& address = layout_->addresses_[global_id];
        return {0, address.owner, address.chunk, placement_epoch_};
      }
      const uint64_t local_id = (global_id - layout_->base_count()) / shard_count_;
      const uint64_t base_chunks = layout_->base_chunks_[shard_id].size();
      return {0, shard_id, base_chunks + local_id / points_per_object_, placement_epoch_};
    }
    const uint64_t local_id = global_id / shard_count_;
    return {0, shard_id, local_id / points_per_object_, placement_epoch_};
  }

  PhysicalLocation SelectForInsert(uint64_t global_id) const {
    return Resolve(global_id);
  }

  uint32_t ResolveLabelShard(uint64_t external_label) const {
    return static_cast<uint32_t>(external_label % shard_count_);
  }

  uint32_t shard_count() const { return shard_count_; }
  uint64_t points_per_object() const { return points_per_object_; }
  uint64_t placement_epoch() const { return placement_epoch_; }
  const std::shared_ptr<const PlacementLayout>& layout() const { return layout_; }

 private:
  uint32_t shard_count_;
  uint64_t points_per_object_;
  uint64_t placement_epoch_;
  std::shared_ptr<const PlacementLayout> layout_;
};

}  // namespace ghnsw
