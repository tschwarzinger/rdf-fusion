/* An extension without Rust: `<http://example.org/c/length>(?x)` returns the number of bytes of a
 * term in N-Triples syntax.
 *
 *   cc -shared -fPIC -O2 -o libext_c.so length.c
 */
#include "rdf_fusion_extension.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void release(struct ArrowArray *array) {
  for (int64_t i = 0; i < array->n_buffers; i++) {
    free((void *)array->buffers[i]);
  }
  free(array->buffers);
  array->release = NULL;
}

static uint32_t length(void *private_data, int64_t num_rows, struct ArrowArray *args,
                       struct ArrowArray *out) {
  (void)private_data;
  struct ArrowArray *arg = &args[0];
  const uint8_t *valid = arg->buffers[0];
  const int32_t *offsets = (const int32_t *)arg->buffers[1] + arg->offset;

  /* At most 19 digits and the datatype. */
  const size_t max_size = 80;
  uint8_t *new_valid = calloc((size_t)num_rows / 8 + 1, 1);
  int32_t *new_offsets = malloc(((size_t)num_rows + 1) * sizeof(int32_t));
  char *values = malloc((size_t)num_rows * max_size + 1);
  const void **buffers = malloc(3 * sizeof(void *));
  if (!new_valid || !new_offsets || !values || !buffers) {
    free(new_valid);
    free(new_offsets);
    free(values);
    free(buffers);
    arg->release(arg);
    return 1;
  }

  int64_t null_count = 0;
  new_offsets[0] = 0;
  for (int64_t row = 0; row < num_rows; row++) {
    int64_t bit = row + arg->offset;
    int32_t size = 0;
    if (valid == NULL || (valid[bit / 8] >> (bit % 8)) & 1) {
      new_valid[row / 8] |= (uint8_t)(1 << (row % 8));
      size = snprintf(values + new_offsets[row], max_size,
                      "\"%d\"^^<http://www.w3.org/2001/XMLSchema#integer>",
                      offsets[row + 1] - offsets[row]);
    } else {
      null_count++;
    }
    new_offsets[row + 1] = new_offsets[row] + size;
  }
  arg->release(arg);

  buffers[0] = new_valid;
  buffers[1] = new_offsets;
  buffers[2] = values;
  memset(out, 0, sizeof(*out));
  out->length = num_rows;
  out->null_count = null_count;
  out->n_buffers = 3;
  out->buffers = buffers;
  out->release = release;
  return 0;
}

static uint32_t register_extension(const rf_host *host) {
  static const rf_text_function function = {1, NULL, length};
  rf_str interface = RF_STR("rdf-fusion.text-function/1");
  rf_str name = RF_STR("http://example.org/c/length");
  return host->register_item(host->context, interface, name, &function);
}

static void encodings(uint64_t *out) { *out = 0; }

/* The target is set by the build. Extensions of the stable tier do not need the other versions. */
#ifndef RF_TARGET
#define RF_TARGET "x86_64-unknown-linux-gnu"
#endif

const rf_manifest *rdf_fusion_extension_entry(void) {
  static const rf_manifest manifest = {
      .magic = RF_MAGIC,
      .abi_version = RF_ABI_VERSION,
      .struct_size = sizeof(rf_manifest),
      .tier = RF_TIER_STABLE,
      .name = RF_STR("c-length"),
      .version = RF_STR("0.1.0"),
      .target = RF_STR(RF_TARGET),
      .encodings = encodings,
      .register_extension = register_extension,
  };
  return &manifest;
}
