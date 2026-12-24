#pragma once

#include <rados/librados.hpp>
#include <stdexcept>
#include <string>

namespace nsvu {

struct CephConnectionOptions {
  std::string conf = "/etc/ceph/ceph.conf";
  std::string client = "client.admin";
  std::string expected_fsid;

  void VerifyFsid(librados::Rados& cluster) const {
    if (expected_fsid.empty()) return;
    std::string actual_fsid;
    const int result = cluster.cluster_fsid(&actual_fsid);
    if (result < 0) {
      throw std::runtime_error("could not read connected Ceph FSID: " + std::to_string(result));
    }
    if (actual_fsid != expected_fsid) {
      throw std::runtime_error("connected Ceph FSID differs from --expected-fsid");
    }
  }
};

}  // namespace nsvu
