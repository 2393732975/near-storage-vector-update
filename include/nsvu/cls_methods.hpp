#pragma once

// Keep the wire names and access flags shared by the CLS and its clients.
#define NSVU_CLS_METHODS(X) \
  X(RdWrTag, store_vector, cls_store_vector) \
  X(RdWrTag, update_label_batch, cls_update_label_batch) \
  X(RdWrTag, cas_label, cls_cas_label) \
  X(RdTag, get_node_vector_batch, cls_get_node_vector_batch) \
  X(RdTag, lookup_label_batch, cls_lookup_label_batch) \
  X(RdTag, get_node_adjacency_batch, cls_get_node_adjacency_batch) \
  X(RdTag, distance_to_local_batch, cls_distance_to_local_batch) \
  X(RdTag, distance_multi_query_batch, cls_distance_multi_query_batch) \
  X(RdTag, timed_noop, cls_timed_noop) \
  X(RdWrTag, set_adjacency_batch, set_adjacency_common) \
  X(RdWrTag, apply_edge_patch_batch, cls_apply_edge_patch_batch) \
  X(RdWrTag, mark_node_stale, cls_mark_node_stale) \
  X(RdTag, get_global_meta, cls_get_global_meta) \
  X(RdWrTag, reserve_insert_id, cls_reserve_insert_id) \
  X(RdWrTag, finalize_insert, cls_finalize_insert) \
  X(RdWrTag, cas_global_meta, cls_cas_global_meta)

#ifdef NSVU_TYPED_CLS
#include <rados/cls_traits.hpp>

namespace nsvu::cls {

struct ClassId {
  static constexpr auto name = "hnsw_global";
};

namespace method {
#define NSVU_DECLARE_METHOD(tag, name, handler) \
  inline constexpr auto name = ClsMethod<tag, ClassId>(#name);
NSVU_CLS_METHODS(NSVU_DECLARE_METHOD)
#undef NSVU_DECLARE_METHOD
}  // namespace method

}  // namespace nsvu::cls
#endif
