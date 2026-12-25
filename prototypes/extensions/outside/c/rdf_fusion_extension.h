/* The frozen part of the extension ABI. Must match `sdk/src/abi.rs`. */
#ifndef RDF_FUSION_EXTENSION_H
#define RDF_FUSION_EXTENSION_H

#include <stddef.h>
#include <stdint.h>

#define RF_MAGIC UINT64_C(0x5244465553455854)
#define RF_ABI_VERSION 1u
#define RF_TIER_STABLE 0u

#define RF_OK 0u
#define RF_UNKNOWN_INTERFACE 1u
#define RF_ERROR 2u

/* A borrowed UTF-8 string without a terminating zero. */
typedef struct {
  const char *ptr;
  size_t len;
} rf_str;

#define RF_STR(literal) {(literal), sizeof(literal) - 1}

/* Only valid during the call of `register_extension`. */
typedef struct {
  uint32_t struct_size;
  uint32_t abi_version;
  void *context;
  uint32_t (*register_item)(void *context, rf_str interface, rf_str name, const void *item);
  uint32_t (*service)(void *context, rf_str interface, void *out);
  void (*error)(void *context, rf_str message);
} rf_host;

/* The first four fields never change. New fields are only appended. */
typedef struct {
  uint64_t magic;
  uint32_t abi_version;
  uint32_t struct_size;
  uint32_t tier;
  uint32_t plan_format;
  rf_str name;
  rf_str version;
  rf_str rdf_fusion_version;
  rf_str datafusion_version;
  rf_str arrow_version;
  rf_str rustc_version;
  rf_str target;
  void (*encodings)(uint64_t *out);
  uint32_t (*register_extension)(const rf_host *host);
} rf_manifest;

/* The Arrow C data interface: https://arrow.apache.org/docs/format/CDataInterface.html */
#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE
struct ArrowArray {
  int64_t length;
  int64_t null_count;
  int64_t offset;
  int64_t n_buffers;
  int64_t n_children;
  const void **buffers;
  struct ArrowArray **children;
  struct ArrowArray *dictionary;
  void (*release)(struct ArrowArray *);
  void *private_data;
};
#endif

/* The interface "rdf-fusion.text-function/1".
 *
 * The arguments and the result are arrays of type utf8. Each value is a term in N-Triples syntax,
 * and null is an error or an unbound variable. `call` must release the arguments. */
typedef struct {
  uint32_t num_args;
  void *private_data;
  uint32_t (*call)(void *private_data, int64_t num_rows, struct ArrowArray *args,
                   struct ArrowArray *out);
} rf_text_function;

/* The symbol that each extension exports. */
#if defined(_WIN32)
__declspec(dllexport)
#endif
const rf_manifest *rdf_fusion_extension_entry(void);

#endif
