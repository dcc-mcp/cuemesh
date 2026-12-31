#ifndef CUEMESH_ABI_H
#define CUEMESH_ABI_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#if defined(_WIN32)
#define CUEMESH_API __declspec(dllimport)
#else
#define CUEMESH_API
#endif

typedef struct CuemeshHandle CuemeshHandle;

typedef struct CuemeshAbiVersion {
  uint32_t struct_size;
  uint16_t major;
  uint16_t minor;
  uint16_t patch;
  uint16_t reserved;
} CuemeshAbiVersion;

CUEMESH_API int32_t cuemesh_abi_version_v1(CuemeshAbiVersion *out_version);
CUEMESH_API void cuemesh_free_string_v1(char *ptr);

CUEMESH_API CuemeshHandle *cuemesh_start_or_attach_v1(
    const char *config_json,
    char **out_endpoint_json,
    char **out_error_json);

CUEMESH_API char *cuemesh_endpoint_json_v1(const CuemeshHandle *handle);

CUEMESH_API int32_t cuemesh_http_request_v1(
    const CuemeshHandle *handle,
    const char *method,
    const char *path,
    const char *body_json,
    char **out_response_body,
    char **out_error_json);

CUEMESH_API void cuemesh_stop_v1(CuemeshHandle *handle);

#ifdef __cplusplus
}
#endif

#endif /* CUEMESH_ABI_H */
