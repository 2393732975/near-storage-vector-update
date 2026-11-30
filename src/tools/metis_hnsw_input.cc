#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <queue>
#include <stdexcept>
#include <string>
#include <system_error>
#include <vector>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace {

class MappedFile {
 public:
  explicit MappedFile(const std::string& path) {
    const int fd = open(path.c_str(), O_RDONLY);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), path);
    struct stat info {};
    if (fstat(fd, &info) != 0) {
      const int error = errno;
      close(fd);
      throw std::system_error(error, std::generic_category(), path);
    }
    if (!S_ISREG(info.st_mode) || info.st_size <= 0 ||
        static_cast<uintmax_t>(info.st_size) > std::numeric_limits<size_t>::max()) {
      close(fd);
      throw std::runtime_error("invalid mapped file: " + path);
    }
    size_ = static_cast<size_t>(info.st_size);
    void* mapping = mmap(nullptr, size_, PROT_READ, MAP_PRIVATE, fd, 0);
    const int error = errno;
    close(fd);
    if (mapping == MAP_FAILED) {
      throw std::system_error(error, std::generic_category(), path);
    }
    data_ = static_cast<const char*>(mapping);
  }

  ~MappedFile() { munmap(const_cast<char*>(data_), size_); }

  MappedFile(const MappedFile&) = delete;
  MappedFile& operator=(const MappedFile&) = delete;

  const char* bytes(size_t offset, size_t length) const {
    if (offset > size_ || length > size_ - offset) {
      throw std::runtime_error("truncated binary input");
    }
    return data_ + offset;
  }

  template <typename T>
  T read(size_t offset) const {
    T value;
    std::memcpy(&value, bytes(offset, sizeof(T)), sizeof(T));
    return value;
  }

  size_t size() const { return size_; }

 private:
  const char* data_ = nullptr;
  size_t size_ = 0;
};

template <typename T>
T load(const char* data) {
  T value;
  std::memcpy(&value, data, sizeof(T));
  return value;
}

// hnswlib's saveIndex is a native binary format. The experiment caches use
// the 64-bit little-endian layout, uint32_t internal IDs, and float vectors.
struct CacheHeader {
  uint64_t level0_offset;
  uint64_t capacity;
  uint64_t count;
  uint64_t stride;
  uint64_t label_offset;
  uint64_t vector_offset;
  int32_t max_level;
  uint32_t entry;
  uint64_t max_m;
  uint64_t max_m0;
  uint64_t m;
  double level_multiplier;
  uint64_t ef_construction;
};

static_assert(sizeof(CacheHeader) == 96, "unsupported native cache ABI");
static_assert(sizeof(size_t) == 8 && sizeof(float) == 4, "unsupported host ABI");

constexpr size_t kListHeader = sizeof(uint32_t);

class FrozenGraph {
 public:
  explicit FrozenGraph(const std::string& path) : file_(path), header_(file_.read<CacheHeader>(0)) {
    const uint32_t byte_order = 1;
    if (*reinterpret_cast<const unsigned char*>(&byte_order) != 1) {
      throw std::runtime_error("the frozen cache requires a little-endian host");
    }
    if (header_.count == 0 || header_.count > header_.capacity ||
        header_.count > std::numeric_limits<uint32_t>::max() ||
        header_.entry >= header_.count || header_.max_level < 0 ||
        header_.max_level > 255 || header_.max_m == 0 || header_.max_m > UINT16_MAX ||
        header_.max_m0 == 0 || header_.max_m0 > UINT16_MAX ||
        header_.label_offset > file_.size() ||
        header_.level0_offset != 0 ||
        header_.vector_offset != kListHeader + header_.max_m0 * sizeof(uint32_t) ||
        header_.label_offset <= header_.vector_offset ||
        (header_.label_offset - header_.vector_offset) % sizeof(float) ||
        header_.stride != header_.label_offset + sizeof(uint64_t) ||
        header_.count > (file_.size() - sizeof(CacheHeader)) / header_.stride) {
      throw std::runtime_error("invalid or unsupported hnswlib cache header");
    }

    labels_.resize(header_.count);
    upper_.resize(header_.count);
    levels_.resize(header_.count);
    std::vector<bool> seen(header_.count);
    size_t position = sizeof(CacheHeader) + header_.count * header_.stride;
    int highest_level = 0;
    for (size_t id = 0; id < header_.count; ++id) {
      const char* base = base_record(id);
      const auto label = load<uint64_t>(base + header_.label_offset);
      if (label >= header_.count || seen[label]) {
        throw std::runtime_error("expected global IDs to be a permutation of [0, node count)");
      }
      if (static_cast<unsigned char>(base[2]) & 1) {
        throw std::runtime_error("expected an initial graph without deleted nodes");
      }
      labels_[id] = label;
      seen[label] = true;

      const uint32_t bytes = file_.read<uint32_t>(position);
      position += sizeof(bytes);
      if (bytes % level_stride() || bytes / level_stride() > static_cast<size_t>(header_.max_level)) {
        throw std::runtime_error("invalid upper-layer link block");
      }
      upper_[id] = file_.bytes(position, bytes);
      levels_[id] = bytes / level_stride();
      highest_level = std::max(highest_level, static_cast<int>(levels_[id]));
      position += bytes;
    }
    if (position != file_.size() || highest_level != header_.max_level ||
        levels_[header_.entry] != highest_level) {
      throw std::runtime_error("index length or entry point does not match cache header");
    }
  }

  size_t count() const { return header_.count; }
  size_t dimension() const { return (header_.label_offset - header_.vector_offset) / sizeof(float); }
  int max_level() const { return header_.max_level; }
  uint32_t entry() const { return header_.entry; }
  uint64_t label(uint32_t id) const { return labels_[id]; }

  const char* vector(uint32_t id) const {
    return base_record(id) + header_.vector_offset;
  }

  void neighbors(uint32_t node, int level, std::vector<uint32_t>& result) const {
    result.clear();
    const char* row = base_record(node);
    if (level > 0) {
      if (level > levels_[node]) return;
      row = upper_[node] + (level - 1) * level_stride();
    }
    // The lower 16 bits store the count. The remaining bytes hold flags.
    const size_t count = load<uint16_t>(row);
    if (count > (level == 0 ? header_.max_m0 : header_.max_m)) {
      throw std::runtime_error("out-of-range link count");
    }
    for (size_t index = 0; index < count; ++index) {
      const auto neighbor = load<uint32_t>(row + kListHeader + index * sizeof(uint32_t));
      if (neighbor >= header_.count || neighbor == node || level > levels_[neighbor]) {
        throw std::runtime_error("invalid cached neighbor");
      }
      result.push_back(neighbor);
    }
  }

 private:
  const char* base_record(size_t internal_id) const {
    return file_.bytes(sizeof(CacheHeader) + internal_id * header_.stride, header_.stride);
  }

  size_t level_stride() const { return kListHeader + header_.max_m * sizeof(uint32_t); }

  MappedFile file_;
  CacheHeader header_;
  std::vector<uint64_t> labels_;
  std::vector<const char*> upper_;
  std::vector<uint8_t> levels_;
};

struct Options {
  std::string index_cache;
  std::string edges;
  std::string queries;
  std::string traces;
  std::string metric = "l2";
  std::string query_kind = "f32";
  size_t ef = 256;
  size_t query_offset = 0;
  size_t query_count = 0;
};

size_t ParseNumber(const std::string& value) {
  size_t used = 0;
  if (value.empty() || value.front() == '-') {
    throw std::invalid_argument("expected an unsigned integer");
  }
  const uint64_t number = std::stoull(value, &used);
  if (used != value.size()) throw std::invalid_argument("expected an unsigned integer");
  return number;
}

Options ParseOptions(int argc, char** argv) {
  Options options;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (i + 1 == argc) throw std::invalid_argument("missing argument for " + arg);
    const std::string value = argv[++i];
    if (arg == "--index-cache") options.index_cache = value;
    else if (arg == "--edges") options.edges = value;
    else if (arg == "--queries") options.queries = value;
    else if (arg == "--traces") options.traces = value;
    else if (arg == "--metric") options.metric = value;
    else if (arg == "--query-kind") options.query_kind = value;
    else if (arg == "--ef") options.ef = ParseNumber(value);
    else if (arg == "--query-offset") options.query_offset = ParseNumber(value);
    else if (arg == "--query-count") options.query_count = ParseNumber(value);
    else throw std::invalid_argument("unknown argument: " + arg);
  }
  if (options.index_cache.empty() || (options.edges.empty() && options.traces.empty()) ||
      options.queries.empty() != options.traces.empty() || options.ef == 0 ||
      (options.metric != "l2" && options.metric != "ip") ||
      (options.query_kind != "f32" && options.query_kind != "u8")) {
    throw std::invalid_argument("invalid options, see --help");
  }
  return options;
}

std::ofstream Output(const std::string& path) {
  if (std::filesystem::exists(path)) {
    throw std::runtime_error("output already exists: " + path);
  }
  std::ofstream stream(path);
  if (!stream) throw std::runtime_error("cannot open output: " + path);
  return stream;
}

void Finish(std::ofstream& stream) {
  stream.close();
  if (!stream) throw std::runtime_error("writing output failed");
}

void ExportEdges(const FrozenGraph& graph, const std::string& path) {
  auto out = Output(path);
  std::vector<uint32_t> neighbors;
  for (size_t node = 0; node < graph.count(); ++node) {
    graph.neighbors(node, 0, neighbors);
    for (uint32_t neighbor : neighbors) {
      out << graph.label(node) << '\t' << graph.label(neighbor) << '\n';
    }
  }
  Finish(out);
}

float Distance(const FrozenGraph& graph, uint32_t id, const std::vector<float>& query, bool ip) {
  const char* vector = graph.vector(id);
  float result = 0;
  for (size_t i = 0; i < query.size(); ++i) {
    const auto value = load<float>(vector + i * sizeof(float));
    if (ip) {
      result += query[i] * value;
    } else {
      const float diff = query[i] - value;
      result += diff * diff;
    }
  }
  if (!std::isfinite(result)) throw std::runtime_error("nonfinite distance");
  return ip ? 1.0f - result : result;
}

void Trace(std::ostream& out, const FrozenGraph& graph, size_t query, int level,
           const std::vector<uint32_t>& candidates) {
  if (candidates.empty()) return;
  out << query << '\t' << level << '\t';
  for (size_t i = 0; i < candidates.size(); ++i) {
    if (i > 0) out << ',';
    out << graph.label(candidates[i]);
  }
  out << '\n';
}

struct Neighbor {
  float distance;
  uint32_t id;
};

struct ClosestFirst {
  bool operator()(Neighbor a, Neighbor b) const { return a.distance > b.distance; }
};

struct FarthestFirst {
  bool operator()(Neighbor a, Neighbor b) const { return a.distance < b.distance; }
};

void ReplaySearch(const FrozenGraph& graph, size_t query_id, const std::vector<float>& query,
                  size_t ef, bool ip, std::vector<bool>& visited, std::ostream& out) {
  uint32_t entry = graph.entry();
  std::vector<uint32_t> neighbors;
  std::vector<uint32_t> scored;
  for (int level = graph.max_level(); level > 0; --level) {
    Trace(out, graph, query_id, level, {entry});
    float entry_distance = Distance(graph, entry, query, ip);
    while (true) {
      graph.neighbors(entry, level, neighbors);
      Trace(out, graph, query_id, level, neighbors);
      const uint32_t previous = entry;
      for (const auto id : neighbors) {
        const float distance = Distance(graph, id, query, ip);
        if (distance < entry_distance) {
          entry = id;
          entry_distance = distance;
        }
      }
      if (entry == previous) break;
    }
  }

  std::fill(visited.begin(), visited.end(), false);
  std::priority_queue<Neighbor, std::vector<Neighbor>, ClosestFirst> candidates;
  std::priority_queue<Neighbor, std::vector<Neighbor>, FarthestFirst> top;
  Trace(out, graph, query_id, 0, {entry});
  const Neighbor first{Distance(graph, entry, query, ip), entry};
  candidates.push(first);
  top.push(first);
  visited[entry] = true;
  while (!candidates.empty() && candidates.top().distance <= top.top().distance) {
    const auto node = candidates.top().id;
    candidates.pop();
    graph.neighbors(node, 0, neighbors);
    scored.clear();
    for (const auto id : neighbors) {
      if (!visited[id]) {
        visited[id] = true;
        scored.push_back(id);
      }
    }
    Trace(out, graph, query_id, 0, scored);
    for (const auto id : scored) {
      const float distance = Distance(graph, id, query, ip);
      if (top.size() < ef || distance < top.top().distance) {
        candidates.push({distance, id});
        top.push({distance, id});
        if (top.size() > ef) top.pop();
      }
    }
  }
}

void ExportTraces(const FrozenGraph& graph, const Options& options) {
  const MappedFile input(options.queries);
  const uint32_t rows = input.read<uint32_t>(0);
  const uint32_t dim = input.read<uint32_t>(sizeof(rows));
  const bool float_input = options.query_kind == "f32";
  const size_t row_size = static_cast<size_t>(dim) * (float_input ? sizeof(float) : 1);
  constexpr size_t header_size = 2 * sizeof(uint32_t);
  if (dim == 0 || dim != graph.dimension() || options.query_offset >= rows ||
      rows > (input.size() - header_size) / row_size ||
      input.size() != header_size + rows * row_size) {
    throw std::runtime_error("invalid query dimensions, range, or file length");
  }
  const size_t available = rows - options.query_offset;
  const size_t count = options.query_count ? options.query_count : available;
  if (count > available) throw std::runtime_error("query count exceeds available rows");

  auto out = Output(options.traces);
  std::vector<float> query(dim);
  std::vector<bool> visited(graph.count());
  for (size_t row = options.query_offset; row < options.query_offset + count; ++row) {
    const char* source = input.bytes(header_size + row * row_size, row_size);
    for (size_t i = 0; i < dim; ++i) {
      query[i] = float_input ? load<float>(source + i * sizeof(float))
                             : static_cast<unsigned char>(source[i]);
      if (!std::isfinite(query[i])) throw std::runtime_error("nonfinite query component");
    }
    ReplaySearch(graph, row, query, options.ef, options.metric == "ip", visited, out);
  }
  Finish(out);
}

}  // namespace

int main(int argc, char** argv) {
  if (argc == 2 && std::string(argv[1]) == "--help") {
    std::cout
        << "Usage: metis_hnsw_input --index-cache FILE [--edges TSV]\n"
        << "       [--queries FBIN --traces TSV [--query-offset N] [--query-count N]\n"
        << "        [--query-kind f32|u8] [--ef N] [--metric l2|ip]]\n"
        << "Edges are directed layer-0 edges: source<TAB>target.\n"
        << "Trace rows are query index<TAB>layer<TAB>comma-separated candidate IDs.\n"
        << "Replay uses the initial graph and a one-node search frontier.\n";
    return 0;
  }
  try {
    const auto options = ParseOptions(argc, argv);
    const FrozenGraph graph(options.index_cache);
    if (!options.edges.empty()) ExportEdges(graph, options.edges);
    if (!options.traces.empty()) ExportTraces(graph, options);
    std::cout << "Nodes: " << graph.count() << ", dimensions: " << graph.dimension() << '\n';
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "metis_hnsw_input: " << error.what() << '\n';
    return 1;
  }
}
