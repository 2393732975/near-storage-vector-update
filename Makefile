CEPH_SRC ?=
HNSWLIB_INCLUDE ?=
BUILD_DIR ?= build
CXX ?= g++
CEPH_BUILD ?=
CEPH_LIBDIR ?= /usr/lib/ceph
CEPH_COMMON_LIB ?= $(CEPH_LIBDIR)/libceph-common.so.2
NSVU_TYPED_CLS ?= 0
CXX_STANDARD ?= $(if $(filter 1,$(NSVU_TYPED_CLS)),gnu++23,gnu++17)
CPPFLAGS := $(if $(CEPH_BUILD),-I$(CEPH_BUILD)/include -I$(CEPH_BUILD)/src/include -I$(CEPH_BUILD)/boost/include -I$(CEPH_BUILD)/boost/src/Boost -I$(CEPH_SRC)/fmt/include) -I$(CEPH_SRC) -I$(CEPH_SRC)/include -I$(CEPH_SRC)/objclass -Iinclude
CPPFLAGS += $(if $(filter 1,$(NSVU_TYPED_CLS)),-DNSVU_TYPED_CLS)
CXXFLAGS := -O2 -std=$(CXX_STANDARD) -Wall -Wextra
LDFLAGS := -L$(CEPH_LIBDIR) -Wl,-rpath,$(CEPH_LIBDIR)
LDLIBS := -lrados $(CEPH_COMMON_LIB) -pthread
CLS_HEADERS := include/nsvu/cls_client.hpp include/nsvu/cls_methods.hpp
CEPH_CONNECTION_HEADER := include/nsvu/ceph_connection.hpp

.PHONY: all check clean check-config

all: check-config $(BUILD_DIR)/libcls_hnsw_global.so $(BUILD_DIR)/nsvu-update-coordinator $(BUILD_DIR)/nsvu-base-importer $(BUILD_DIR)/nsvu-index-checker $(BUILD_DIR)/nsvu-cls-replay-probe

check-config:
	@test -n "$(CEPH_SRC)" || (echo "Set CEPH_SRC to the Ceph src directory."; exit 2)
	@test -n "$(HNSWLIB_INCLUDE)" || (echo "Set HNSWLIB_INCLUDE to hnswlib/include."; exit 2)

$(BUILD_DIR):
	mkdir -p $@

$(BUILD_DIR)/libcls_hnsw_global.so: src/cls/hnsw_cls.cc include/nsvu/protocol.hpp include/nsvu/cls_methods.hpp | $(BUILD_DIR)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -fPIC -shared -o $@ $<

$(BUILD_DIR)/nsvu-update-coordinator: src/coordinator/update_coordinator.cc include/nsvu/protocol.hpp include/nsvu/placement.hpp include/nsvu/frontier.hpp include/nsvu/baseline_observation.hpp $(CLS_HEADERS) $(CEPH_CONNECTION_HEADER) | $(BUILD_DIR)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(LDFLAGS) -o $@ $< $(LDLIBS)

$(BUILD_DIR)/nsvu-base-importer: src/importer/base_index_importer.cc include/nsvu/protocol.hpp include/nsvu/placement.hpp include/nsvu/import_batches.hpp $(CEPH_CONNECTION_HEADER) | $(BUILD_DIR)
	$(CXX) $(CPPFLAGS) -I$(HNSWLIB_INCLUDE) $(CXXFLAGS) -fopenmp $(LDFLAGS) -o $@ $< $(LDLIBS)

$(BUILD_DIR)/nsvu-index-checker: src/tools/index_checker.cc include/nsvu/protocol.hpp include/nsvu/placement.hpp $(CEPH_CONNECTION_HEADER) | $(BUILD_DIR)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(LDFLAGS) -o $@ $< $(LDLIBS)

$(BUILD_DIR)/metis-hnsw-input: src/tools/metis_hnsw_input.cc | $(BUILD_DIR)
	$(CXX) $(CXXFLAGS) -o $@ $<

$(BUILD_DIR)/nsvu-cls-replay-probe: src/tools/cls_replay_probe.cc include/nsvu/protocol.hpp $(CLS_HEADERS) $(CEPH_CONNECTION_HEADER) | $(BUILD_DIR)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(LDFLAGS) -o $@ $< $(LDLIBS)

$(BUILD_DIR)/protocol-roundtrip-test: tests/protocol_roundtrip.cc include/nsvu/protocol.hpp | $(BUILD_DIR)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(LDFLAGS) -o $@ $< $(CEPH_COMMON_LIB) -pthread

$(BUILD_DIR)/placement-resolver-test: tests/placement_resolver_test.cc include/nsvu/placement.hpp | $(BUILD_DIR)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -o $@ $<

$(BUILD_DIR)/frontier-window-test: tests/frontier_window_test.cc include/nsvu/frontier.hpp | $(BUILD_DIR)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -o $@ $<

$(BUILD_DIR)/import-batches-test: tests/import_batches_test.cc include/nsvu/import_batches.hpp | $(BUILD_DIR)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -pthread -o $@ $<

$(BUILD_DIR)/baseline-observation-test: tests/baseline_observation_test.cc include/nsvu/baseline_observation.hpp | $(BUILD_DIR)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -o $@ $<

check: check-config $(BUILD_DIR)/protocol-roundtrip-test $(BUILD_DIR)/placement-resolver-test $(BUILD_DIR)/frontier-window-test $(BUILD_DIR)/import-batches-test $(BUILD_DIR)/baseline-observation-test
	$(BUILD_DIR)/protocol-roundtrip-test
	$(BUILD_DIR)/placement-resolver-test
	$(BUILD_DIR)/frontier-window-test
	$(BUILD_DIR)/import-batches-test
	$(BUILD_DIR)/baseline-observation-test

clean:
	rm -rf $(BUILD_DIR)
