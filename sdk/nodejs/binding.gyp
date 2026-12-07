{
  "targets": [
    {
      "target_name": "otlp_mmap_native",
      "sources": [
        "native/addon.cpp"
      ],
      "include_dirs": [
        "native"
      ],
      "cflags_cc": [
        "-std=c++20",
        "-O3",
        "-Wall",
        "-Wextra",
        "-Werror",
        "-Wpedantic",
        "-fexceptions"
      ],
      "cflags_cc!": [
        "-fno-exceptions"
      ],
      "defines": [
        "NAPI_VERSION=9"
      ]
    }
  ]
}
