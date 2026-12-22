#pragma once

#include <cerrno>
#include <string_view>
#include <rados/librados.hpp>

#include "nsvu/cls_methods.hpp"

namespace nsvu::cls {

#ifdef NSVU_TYPED_CLS
template <typename Tag>
int ExecTyped(
    librados::IoCtx& io, const std::string& oid,
    const ClsMethod<Tag, ClassId>& method, ceph::bufferlist& in, ceph::bufferlist& out) {
  if constexpr (FlagTraits<Tag>::is_readonly) {
    return io.exec(oid, method, in, out);
  } else {
    librados::ObjectWriteOperation operation;
    int method_result = 0;
    operation.exec(method, in, &out, &method_result);
    const int result = io.operate(oid, &operation, librados::OPERATION_RETURNVEC);
    return result < 0 ? result : method_result;
  }
}
#endif

inline int Exec(
    librados::IoCtx& io, const std::string& oid, const char* method_name,
    ceph::bufferlist& in, ceph::bufferlist& out) {
#ifdef NSVU_TYPED_CLS
  const std::string_view name(method_name);
#define NSVU_DISPATCH_METHOD(tag, operation, handler) \
  if (name == #operation) return ExecTyped(io, oid, method::operation, in, out);
  NSVU_CLS_METHODS(NSVU_DISPATCH_METHOD)
#undef NSVU_DISPATCH_METHOD
  return -EINVAL;
#else
  return io.exec(oid, "hnsw_global", method_name, in, out);
#endif
}

}  // namespace nsvu::cls
