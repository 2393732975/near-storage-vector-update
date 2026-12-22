#include "include/ceph_assert.h"

#include <cstdint>
#include <iostream>
#include <stdexcept>

#include "nsvu/protocol.hpp"

namespace {

void Require(bool condition, const char* message) {
  if (!condition) {
    throw std::runtime_error(message);
  }
}

void TestEdgePatchBatch() {
  ghnsw::EdgePatchBatchRequest request;
  request.update_id = 101;
  request.max_neighbors = 24;
  ghnsw::AdjacencyBlob patch;
  patch.global_id = 42;
  patch.level_count = 2;
  patch.neighbors = {{7, 9}, {11}};
  request.entries.push_back(patch);

  ceph::bufferlist encoded;
  request.encode(encoded);
  auto iterator = encoded.cbegin();
  ghnsw::EdgePatchBatchRequest decoded;
  decoded.decode(iterator);

  Require(decoded.update_id == 101, "patch update_id did not round-trip");
  Require(decoded.max_neighbors == 24, "max_neighbors did not round-trip");
  Require(decoded.entries.size() == 1, "patch count did not round-trip");
  Require(decoded.entries[0].global_id == 42, "patch id did not round-trip");
  Require(decoded.entries[0].level_count == 2, "level count did not round-trip");
  Require(decoded.entries[0].neighbors == patch.neighbors, "neighbors did not round-trip");
}

void TestInsertLifecycle() {
  ghnsw::ReserveInsertRequest reserve;
  reserve.update_id = 202;
  ceph::bufferlist reserve_encoded;
  reserve.encode(reserve_encoded);
  auto reserve_it = reserve_encoded.cbegin();
  ghnsw::ReserveInsertRequest reserve_decoded;
  reserve_decoded.decode(reserve_it);
  Require(reserve_decoded.update_id == reserve.update_id,
          "reservation update_id did not round-trip");

  ghnsw::ReserveInsertReply reply;
  reply.global_id = 303;
  reply.search_meta.next_global_id = 303;
  reply.search_meta.cur_element_count = 300;
  ceph::bufferlist reply_encoded;
  reply.encode(reply_encoded);
  auto reply_it = reply_encoded.cbegin();
  ghnsw::ReserveInsertReply reply_decoded;
  reply_decoded.decode(reply_it);
  Require(reply_decoded.global_id == reply.global_id,
          "reserved global_id did not round-trip");
  Require(reply_decoded.search_meta.next_global_id == 303 &&
              reply_decoded.search_meta.cur_element_count == 300,
          "reservation search meta did not round-trip");

  ghnsw::FinalizeInsertRequest finalize;
  finalize.update_id = 202;
  finalize.global_id = 303;
  finalize.level = 4;
  ceph::bufferlist finalize_encoded;
  finalize.encode(finalize_encoded);
  auto finalize_it = finalize_encoded.cbegin();
  ghnsw::FinalizeInsertRequest finalize_decoded;
  finalize_decoded.decode(finalize_it);
  Require(finalize_decoded.update_id == finalize.update_id &&
              finalize_decoded.global_id == finalize.global_id &&
              finalize_decoded.level == finalize.level,
          "finalize request did not round-trip");
}

void TestClsWriteReplySizes() {
  ghnsw::RequestEnvelope envelope;
  // Vampire records replies from write operations using RETURNVEC. The
  // deployment needs to keep its OSD limit in sync with these wire sizes.
  envelope.opcode = static_cast<uint32_t>(ghnsw::Opcode::kReserveInsertId);
  Require(ghnsw::EncodeResponse(envelope, ghnsw::ReserveInsertReply{}).length() == 112,
          "reservation reply size changed; review the Ceph write reply limit");
  envelope.opcode = static_cast<uint32_t>(ghnsw::Opcode::kFinalizeInsert);
  Require(ghnsw::EncodeResponse(envelope, ghnsw::StatusReply{}).length() == 52,
          "status reply size changed; review the Ceph write reply limit");
}

void TestVectorRef() {
  ghnsw::VectorRef reference;
  reference.global_id = 99;
  reference.external_label = 1234;
  reference.offset = 4096;
  reference.bytes = 512;
  reference.dim = 128;
  reference.vector_kind = ghnsw::kVectorKindF32;
  reference.flags = ghnsw::kVectorFlagActive;
  reference.level = 3;

  ceph::bufferlist encoded;
  reference.encode(encoded);
  auto iterator = encoded.cbegin();
  ghnsw::VectorRef decoded;
  decoded.decode(iterator);

  Require(decoded.global_id == reference.global_id, "global_id did not round-trip");
  Require(decoded.external_label == reference.external_label,
          "external_label did not round-trip");
  Require(decoded.offset == reference.offset && decoded.bytes == reference.bytes,
          "payload location did not round-trip");
  Require(decoded.dim == reference.dim && decoded.vector_kind == reference.vector_kind,
          "vector schema did not round-trip");
  Require(decoded.flags == reference.flags && decoded.level == reference.level,
          "vector state did not round-trip");
}

void TestCasLabel() {
  ghnsw::CasLabelRequest request;
  request.external_label = 17;
  request.expected_global_id = 23;
  request.replacement_global_id = 29;
  request.expect_missing = false;

  ceph::bufferlist encoded;
  request.encode(encoded);
  auto iterator = encoded.cbegin();
  ghnsw::CasLabelRequest decoded;
  decoded.decode(iterator);

  Require(decoded.external_label == request.external_label,
          "label did not round-trip");
  Require(decoded.expected_global_id == request.expected_global_id,
          "expected label target did not round-trip");
  Require(decoded.replacement_global_id == request.replacement_global_id,
          "replacement label target did not round-trip");
  Require(decoded.expect_missing == request.expect_missing,
          "expect_missing did not round-trip");
}

void TestRequestEnvelope() {
  ghnsw::IdBatchRequest request;
  request.global_ids = {7, 11, 13};
  ghnsw::RequestEnvelope envelope;
  envelope.opcode = static_cast<uint32_t>(ghnsw::Opcode::kGetNodeVectorBatch);
  envelope.request_id = 101;
  envelope.update_id = 202;
  envelope.expected_version = 303;
  envelope.placement_epoch = 404;

  const ceph::bufferlist encoded = ghnsw::EncodeRequest(envelope, request);
  ghnsw::RequestEnvelope decoded_envelope;
  ghnsw::IdBatchRequest decoded_request;
  Require(
      ghnsw::DecodeRequest(
          encoded,
          ghnsw::Opcode::kGetNodeVectorBatch,
          &decoded_envelope,
          &decoded_request) == 0,
      "versioned request did not decode");
  Require(decoded_envelope.request_id == 101, "request_id did not round-trip");
  Require(decoded_envelope.update_id == 202, "update_id did not round-trip");
  Require(
      decoded_envelope.expected_version == 303,
      "expected_version did not round-trip");
  Require(
      decoded_envelope.placement_epoch == 404,
      "placement_epoch did not round-trip");
  Require(decoded_request.global_ids == request.global_ids, "payload did not round-trip");

  envelope.schema_version = ghnsw::kProtocolSchemaVersion + 1;
  const ceph::bufferlist unknown_version = ghnsw::EncodeRequest(envelope, request);
  Require(
      ghnsw::DecodeRequest(
          unknown_version,
          ghnsw::Opcode::kGetNodeVectorBatch,
          &decoded_envelope,
          &decoded_request) == -EPROTONOSUPPORT,
      "unknown schema version was not rejected");

  envelope.schema_version = ghnsw::kProtocolSchemaVersion;
  const ceph::bufferlist wrong_opcode = ghnsw::EncodeRequest(envelope, request);
  Require(
      ghnsw::DecodeRequest(
          wrong_opcode,
          ghnsw::Opcode::kLookupLabelBatch,
          &decoded_envelope,
          &decoded_request) == -EINVAL,
      "unexpected opcode was not rejected");

  ghnsw::StatusReply response;
  response.status = 0;
  response.count = 3;
  envelope.opcode =
      static_cast<uint32_t>(ghnsw::Opcode::kGetNodeVectorBatch);
  const ceph::bufferlist encoded_response =
      ghnsw::EncodeResponse(envelope, response);
  ghnsw::RequestEnvelope response_envelope;
  ghnsw::StatusReply decoded_response;
  Require(
      ghnsw::DecodeResponse(
          encoded_response,
          ghnsw::Opcode::kGetNodeVectorBatch,
          &response_envelope,
          &decoded_response) == 0,
      "versioned response did not decode");
  Require(
      response_envelope.request_id == envelope.request_id,
      "response did not echo request_id");
  Require(decoded_response.count == 3, "response payload did not round-trip");
}

void TestDistanceMultiQueryBatch() {
  ghnsw::DistanceMultiQueryBatchRequest request;
  ghnsw::DistanceMultiQuerySubrequest first;
  first.subrequest_id = 41;
  first.query_vector = std::string(8, '\x01');
  first.dim = 8;
  first.vector_kind = ghnsw::kVectorKindU8;
  first.metric = ghnsw::kMetricL2;
  first.global_ids = {11, 13};
  ghnsw::DistanceMultiQuerySubrequest second = first;
  second.subrequest_id = 43;
  second.query_vector = std::string(8, '\x02');
  second.global_ids = {13, 17};
  request.subrequests = {first, second};

  ghnsw::RequestEnvelope envelope;
  envelope.opcode =
      static_cast<uint32_t>(ghnsw::Opcode::kDistanceMultiQueryBatch);
  envelope.request_id = 47;
  const ceph::bufferlist encoded = ghnsw::EncodeRequest(envelope, request);
  ghnsw::RequestEnvelope decoded_envelope;
  ghnsw::DistanceMultiQueryBatchRequest decoded;
  Require(
      ghnsw::DecodeRequest(
          encoded,
          ghnsw::Opcode::kDistanceMultiQueryBatch,
          &decoded_envelope,
          &decoded) == 0,
      "multi-query request did not decode");
  Require(decoded.subrequests.size() == 2, "multi-query request count changed");
  Require(
      decoded.subrequests[0].subrequest_id == first.subrequest_id &&
          decoded.subrequests[0].global_ids == first.global_ids &&
          decoded.subrequests[1].query_vector == second.query_vector,
      "multi-query request payload changed");

  ghnsw::DistanceMultiQueryBatchReply reply;
  ghnsw::DistanceMultiQuerySubreply first_reply;
  first_reply.subrequest_id = first.subrequest_id;
  first_reply.distances = {{11, 1.5F}, {13, 2.5F}};
  first_reply.compute_seconds = 0.001;
  ghnsw::DistanceMultiQuerySubreply second_reply;
  second_reply.subrequest_id = second.subrequest_id;
  second_reply.status = -EINVAL;
  reply.subreplies = {first_reply, second_reply};
  reply.cls_total_seconds = 0.004;
  reply.vector_ref_seconds = 0.001;
  reply.payload_read_seconds = 0.002;

  const ceph::bufferlist encoded_reply =
      ghnsw::EncodeResponse(envelope, reply);
  ghnsw::DistanceMultiQueryBatchReply decoded_reply;
  Require(
      ghnsw::DecodeResponse(
          encoded_reply,
          ghnsw::Opcode::kDistanceMultiQueryBatch,
          &decoded_envelope,
          &decoded_reply) == 0,
      "multi-query reply did not decode");
  Require(decoded_reply.subreplies.size() == 2,
          "multi-query reply count changed");
  Require(decoded_reply.subreplies[0].distances == first_reply.distances,
          "multi-query distances changed");
  Require(decoded_reply.subreplies[1].status == -EINVAL,
          "multi-query subrequest status changed");
}

}  // namespace

int main() {
  try {
    TestEdgePatchBatch();
    TestInsertLifecycle();
    TestClsWriteReplySizes();
    TestVectorRef();
    TestCasLabel();
    TestRequestEnvelope();
    TestDistanceMultiQueryBatch();
    std::cout << "protocol round-trip tests passed\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "protocol round-trip test failed: " << error.what() << "\n";
    return 1;
  }
}
