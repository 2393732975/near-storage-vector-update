#include <cstdio>
#include <cstdlib>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

#include <unistd.h>

#include "nsvu/placement.hpp"

namespace {

class LayoutFile {
 public:
  explicit LayoutFile(const std::string& contents) {
    char name[] = "/tmp/nsvu-placement-layout.XXXXXX";
    const int fd = mkstemp(name);
    if (fd == -1) throw std::runtime_error("cannot create test layout file");
    path_ = name;
    close(fd);
    std::ofstream output(path_);
    output << contents;
    output.close();
    if (!output) {
      std::remove(path_.c_str());
      throw std::runtime_error("cannot write test layout file");
    }
  }

  ~LayoutFile() { std::remove(path_.c_str()); }

  const std::string& path() const { return path_; }

 private:
  std::string path_;
};

bool RejectsLayout(const std::string& contents, uint64_t expected_count) {
  const LayoutFile file(contents);
  try {
    ghnsw::PlacementLayout::Load(file.path(), 3, 2, expected_count);
    return false;
  } catch (const std::runtime_error&) {
    return true;
  }
}

void TestExplicitLayout() {
  // Five base IDs give a rotated first owner for appended IDs.
  const LayoutFile file("0\t1\t0\n1\t0\t1\n2\t0\t0\n3\t2\t0\n4\t1\t0\n");
  const auto layout = ghnsw::PlacementLayout::Load(file.path(), 3, 2, 5);
  const ghnsw::PlacementResolver resolver(3, 2, 7, layout);
  if (layout->base_count() != 5 ||
      layout->base_chunks(0) != ghnsw::PlacementLayout::BaseChunks{{2}, {1}} ||
      layout->base_chunks(1) != ghnsw::PlacementLayout::BaseChunks{{0, 4}} ||
      layout->base_chunks(2) != ghnsw::PlacementLayout::BaseChunks{{3}}) {
    throw std::runtime_error("wrong base layout enumeration");
  }

  const std::vector<ghnsw::PhysicalLocation> locations = {
      {0, 1, 0, 7}, {0, 0, 1, 7}, {0, 0, 0, 7}, {0, 2, 0, 7}, {0, 1, 0, 7},
      {0, 2, 1, 7}, {0, 0, 2, 7}, {0, 1, 1, 7}, {0, 2, 1, 7}, {0, 0, 2, 7},
      {0, 1, 1, 7}, {0, 2, 2, 7}, {0, 0, 3, 7}, {0, 1, 2, 7},
  };
  for (uint64_t id = 0; id < locations.size(); ++id) {
    if (!(resolver.Resolve(id) == locations[id]) ||
        !(resolver.SelectForInsert(id) == locations[id]) ||
        resolver.ResolveLabelShard(id) != id % 3) {
      throw std::runtime_error("incorrect explicit placement for ID " + std::to_string(id));
    }
  }

  const LayoutFile same("0\t1\t0\r\n1\t0\t1\r\n2\t0\t0\r\n3\t2\t0\r\n4\t1\t0");
  const auto equivalent = ghnsw::PlacementLayout::Load(same.path(), 3, 2);
  const auto larger_objects = ghnsw::PlacementLayout::Load(file.path(), 3, 3);
  const LayoutFile moved("0\t2\t0\n1\t0\t1\n2\t0\t0\n3\t2\t0\n4\t1\t0\n");
  const auto changed = ghnsw::PlacementLayout::Load(moved.path(), 3, 2);
  if (layout->identity() != equivalent->identity() ||
      layout->identity() == larger_objects->identity() ||
      layout->identity() == changed->identity()) {
    throw std::runtime_error("layout identity does not reflect canonical placement");
  }
  for (const auto& [owners, limit] : {std::pair{4u, 2u}, std::pair{3u, 3u}}) {
    try {
      ghnsw::PlacementResolver invalid(owners, limit, 0, layout);
      (void)invalid;
    } catch (const std::invalid_argument&) {
      continue;
    }
    throw std::runtime_error("resolver accepted incompatible placement layout");
  }

  if (!RejectsLayout("0\t0\t0\n", 2) ||
      !RejectsLayout("0\t0\t0\n1\t0\t0\n", 1) ||
      !RejectsLayout("0\t0\t0\n0\t0\t0\n", 2) ||
      !RejectsLayout("0\t0\t0\n2\t1\t0\n", 2) ||
      !RejectsLayout("0\t3\t0\n", 1) ||
      !RejectsLayout("0\t0\t-1\n", 1) ||
      !RejectsLayout("0\t0\t1\n", 1) ||
      !RejectsLayout("0\t0\t0\n1\t0\t0\n2\t0\t0\n", 3)) {
    throw std::runtime_error("loader accepted an invalid placement layout");
  }
}

}  // namespace

int main() {
  const uint32_t shards = 5;
  const uint64_t points_per_object = 16;
  const uint64_t epoch = 7;
  ghnsw::PlacementResolver resolver(shards, points_per_object, epoch);

  const std::vector<uint64_t> ids = {
      0, 1, 4, 5, 79, 80, 81, 159, 160, 161, 100000000};
  for (const uint64_t id : ids) {
    const auto location = resolver.Resolve(id);
    if (location.group_id != 0 ||
        location.shard_id != static_cast<uint32_t>(id % shards) ||
        location.chunk_id != (id / shards) / points_per_object ||
        location.placement_epoch != epoch ||
        !(resolver.SelectForInsert(id) == location)) {
      std::cerr << "placement mismatch for id " << id << std::endl;
      return 1;
    }
    if (resolver.ResolveLabelShard(id) != id % shards) {
      std::cerr << "label placement mismatch for id " << id << std::endl;
      return 1;
    }
  }

  try {
    ghnsw::PlacementResolver invalid(0, points_per_object);
    (void)invalid;
    std::cerr << "zero shard count was accepted" << std::endl;
    return 1;
  } catch (const std::invalid_argument&) {
  }

  try {
    ghnsw::PlacementResolver invalid(shards, 0);
    (void)invalid;
    std::cerr << "zero points-per-object was accepted" << std::endl;
    return 1;
  } catch (const std::invalid_argument&) {
  }

  TestExplicitLayout();

  std::cout << "placement resolver tests passed" << std::endl;
  return 0;
}
