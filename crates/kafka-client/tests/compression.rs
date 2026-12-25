#![expect(clippy::disallowed_methods, reason = "a test of real threads")]
// SPDX-License-Identifier: (MIT OR Apache-2.0) AND BSD-3-Clause
//! Ported from github.com/twmb/franz-go/pkg/kgo/compression_test.go

use std::sync::Mutex;
use std::thread;

use base64::Engine;
use bytes::Bytes;
use kafka_client::compression::{
    CompressFlag, CompressionCodecConfig, CompressionError, Compressor, DecompressPool,
    Decompressor, KafkaCompression, decompress_record_batch_with_limit, xerial_decode,
};
use kafka_protocol::records::Compression;

// Upstream: github.com/twmb/franz-go/pkg/kgo/compression_test.go::TestCompressionCodecLZ4WithSpecifiedLevel
#[test]
fn test_compression_codec_lz4_with_specified_level() {
    let codec = CompressionCodecConfig::lz4().with_level(512);
    let comp = Compressor::new(&[codec]).unwrap().unwrap();
    let (out, used) = comp
        .compress(b"hello lz4 level 512", CompressFlag::NONE)
        .unwrap();
    assert_eq!(used, KafkaCompression::Lz4);
    let got = Decompressor.decompress(&out, used).unwrap();
    assert_eq!(got, b"hello lz4 level 512");
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/compression_test.go::TestNewCompressor
#[test]
fn test_new_compressor() {
    let cases: Vec<(Vec<CompressionCodecConfig>, bool)> = vec![
        (
            vec![CompressionCodecConfig {
                codec: -1,
                level: 0,
            }],
            true,
        ),
        (vec![CompressionCodecConfig { codec: 5, level: 0 }], true),
        (vec![CompressionCodecConfig::none()], false),
        (
            vec![
                CompressionCodecConfig::gzip(),
                CompressionCodecConfig::none(),
            ],
            false,
        ),
        (
            vec![
                CompressionCodecConfig::snappy(),
                CompressionCodecConfig::none(),
            ],
            false,
        ),
        (vec![CompressionCodecConfig::lz4()], false),
        (vec![CompressionCodecConfig::zstd()], false),
        (
            vec![
                CompressionCodecConfig::zstd(),
                CompressionCodecConfig::lz4(),
            ],
            false,
        ),
        (vec![CompressionCodecConfig::gzip().with_level(127)], false),
        (vec![CompressionCodecConfig::lz4().with_level(127)], false),
        (vec![CompressionCodecConfig::zstd().with_level(127)], false),
        (
            vec![
                CompressionCodecConfig::zstd(),
                CompressionCodecConfig::zstd(),
                CompressionCodecConfig::lz4(),
                CompressionCodecConfig::snappy(),
                CompressionCodecConfig::gzip().with_level(1),
            ],
            false,
        ),
    ];
    for (i, (codecs, fail)) in cases.into_iter().enumerate() {
        let res = Compressor::new(&codecs);
        assert_eq!(res.is_err(), fail, "case #{i}");
    }
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/compression_test.go::TestGzipCompressionLevels
#[test]
fn test_gzip_compression_levels() {
    let chunk = b"abcdefghijklmno pqrs tuvwxy   z0123456789 the quick brown fox ";
    let mut input = Vec::with_capacity(chunk.len() * 2048);
    for _ in 0..2048 {
        input.extend_from_slice(chunk);
    }

    let c1 = Compressor::new(&[CompressionCodecConfig::gzip().with_level(1)])
        .unwrap()
        .unwrap();
    let c9 = Compressor::new(&[CompressionCodecConfig::gzip().with_level(9)])
        .unwrap()
        .unwrap();
    let c_def = Compressor::new(&[CompressionCodecConfig::gzip()])
        .unwrap()
        .unwrap();
    let c_bad = Compressor::new(&[CompressionCodecConfig::gzip().with_level(127)])
        .unwrap()
        .unwrap();

    let (out1, u1) = c1.compress(&input, CompressFlag::NONE).unwrap();
    let (out9, u9) = c9.compress(&input, CompressFlag::NONE).unwrap();
    let (out_def, udef) = c_def.compress(&input, CompressFlag::NONE).unwrap();
    let (out_bad, ubad) = c_bad.compress(&input, CompressFlag::NONE).unwrap();

    assert_eq!(u1, KafkaCompression::Gzip);
    assert_eq!(u9, KafkaCompression::Gzip);
    assert_eq!(udef, KafkaCompression::Gzip);
    assert_eq!(ubad, KafkaCompression::Gzip);
    assert_ne!(out1, out9, "BestSpeed and BestCompression must differ");
    assert_eq!(out_bad, out_def, "invalid level must fall back to default");

    for (i, out) in [out1, out9, out_def, out_bad].into_iter().enumerate() {
        let got = Decompressor
            .decompress(&out, KafkaCompression::Gzip)
            .unwrap();
        assert_eq!(got, input, "roundtrip #{i}");
    }
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/compression_test.go::TestCompressDecompress
#[test]
fn test_compress_decompress() {
    let inputs = [
        b"aB3d".to_vec(),
        b"aB3dEf90Gh12Ij34Kl56Mn78Op90Qr12".to_vec(),
        b"0123456789abcdef".repeat(16),
    ];
    let codec_sets: Vec<Vec<CompressionCodecConfig>> = vec![
        vec![CompressionCodecConfig::none()],
        vec![CompressionCodecConfig::gzip()],
        vec![CompressionCodecConfig::snappy()],
        vec![CompressionCodecConfig::lz4()],
        vec![CompressionCodecConfig::zstd()],
        vec![
            CompressionCodecConfig::zstd(),
            CompressionCodecConfig::lz4(),
        ],
    ];

    for flag in [CompressFlag::NONE, CompressFlag::DISABLE_ZSTD] {
        for codecs in &codec_sets {
            let Some(comp) = Compressor::new(codecs).unwrap() else {
                continue;
            };
            let mut handles = Vec::new();
            for _ in 0..3 {
                let comp = comp.clone();
                let inputs = inputs.clone();
                handles.push(thread::spawn(move || {
                    for inp in &inputs {
                        let (c, used) = comp.compress(inp, flag).unwrap();
                        if flag == CompressFlag::DISABLE_ZSTD {
                            assert_ne!(used, KafkaCompression::Zstd);
                        }
                        let dec = Decompressor.decompress(&c, used).unwrap();
                        assert_eq!(&dec, inp);
                    }
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
        }
    }
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/compression_test.go::TestDecompressBombBounded
#[test]
fn test_decompress_bomb_bounded() {
    let max_bound = 1 << 20;
    let huge = vec![0u8; 8 << 20];
    for codec in [
        KafkaCompression::Gzip,
        KafkaCompression::Snappy,
        KafkaCompression::Lz4,
        KafkaCompression::Zstd,
    ] {
        let comp = Compressor::new(&[CompressionCodecConfig {
            codec: match codec {
                KafkaCompression::None => 0,
                KafkaCompression::Gzip => 1,
                KafkaCompression::Snappy => 2,
                KafkaCompression::Lz4 => 3,
                KafkaCompression::Zstd => 4,
            },
            level: 0,
        }])
        .unwrap()
        .unwrap();
        let (compressed, used) = comp.compress(&huge, CompressFlag::NONE).unwrap();
        assert_eq!(used, codec);
        let mut b = Bytes::from(compressed);
        let err =
            decompress_record_batch_with_limit(&mut b, codec.to_protocol(), max_bound).unwrap_err();
        assert_eq!(
            err.downcast_ref::<CompressionError>(),
            Some(&CompressionError::DecompressedSizeExceeded { limit: max_bound })
        );
    }

    let small = b"abc123 ".repeat(512);
    for codec in [
        KafkaCompression::Gzip,
        KafkaCompression::Snappy,
        KafkaCompression::Lz4,
        KafkaCompression::Zstd,
    ] {
        let comp = Compressor::new(&[CompressionCodecConfig {
            codec: match codec {
                KafkaCompression::None => 0,
                KafkaCompression::Gzip => 1,
                KafkaCompression::Snappy => 2,
                KafkaCompression::Lz4 => 3,
                KafkaCompression::Zstd => 4,
            },
            level: 0,
        }])
        .unwrap()
        .unwrap();
        let (compressed, used) = comp.compress(&small, CompressFlag::NONE).unwrap();
        let mut b = Bytes::from(compressed);
        let got =
            decompress_record_batch_with_limit(&mut b, used.to_protocol(), max_bound).unwrap();
        assert_eq!(got.as_ref(), small.as_slice());
    }

    let chunk = snap::raw::Encoder::new()
        .compress_vec(&vec![0u8; 768 << 10])
        .unwrap();
    let mut xer = Vec::new();
    xer.extend_from_slice(b"\x82SNAPPY\x00");
    xer.extend_from_slice(&[0u8; 8]);
    for _ in 0..2 {
        xer.extend_from_slice(&(chunk.len() as u32).to_be_bytes());
        xer.extend_from_slice(&chunk);
    }
    let mut b = Bytes::from(xer);
    let err =
        decompress_record_batch_with_limit(&mut b, Compression::Snappy, max_bound).unwrap_err();
    assert_eq!(
        err.downcast_ref::<CompressionError>(),
        Some(&CompressionError::DecompressedSizeExceeded { limit: max_bound })
    );
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/compression_test.go::TestDecompressPools
#[test]
fn test_decompress_pools() {
    struct TestPool {
        len: usize,
        cap: usize,
        given_ptr: Mutex<Option<usize>>,
        puts: Mutex<Vec<Vec<u8>>>,
    }
    impl DecompressPool for TestPool {
        fn get_decompress_bytes(&self, _compressed: &[u8], _codec: KafkaCompression) -> Vec<u8> {
            let mut v = vec![0xAAu8; self.cap];
            v.truncate(self.len);
            *self.given_ptr.lock().unwrap() = Some(v.as_ptr() as usize);
            v
        }
        fn put_decompress_bytes(&self, buf: Vec<u8>) {
            self.puts.lock().unwrap().push(buf);
        }
    }

    let in_a = b"batch A 0123456789 ".repeat(4000);
    let xerial_chunk = snap::raw::Encoder::new().compress_vec(&in_a).unwrap();
    let mut xerial_src = b"\x82SNAPPY\x00\x00\x00\x00\x01\x00\x00\x00\x01".to_vec();
    xerial_src.extend_from_slice(&(xerial_chunk.len() as u32).to_be_bytes());
    xerial_src.extend_from_slice(&xerial_chunk);

    let mut inputs = Vec::new();
    for (name, codec_id, codec) in [
        ("gzip", 1, KafkaCompression::Gzip),
        ("snappy", 2, KafkaCompression::Snappy),
        ("lz4", 3, KafkaCompression::Lz4),
        ("zstd", 4, KafkaCompression::Zstd),
    ] {
        let comp = Compressor::new(&[CompressionCodecConfig {
            codec: codec_id,
            level: 0,
        }])
        .unwrap()
        .unwrap();
        let (src, _) = comp.compress(&in_a, CompressFlag::NONE).unwrap();
        inputs.push((name, codec, src));
    }
    inputs.push(("snappy-xerial", KafkaCompression::Snappy, xerial_src));

    let garbage = [0xffu8, 0x00, 0x13, 0x37].repeat(8);
    for (pt_name, len, cap, corrupt) in [
        ("nopool", 0usize, 0usize, false),
        ("fits", 0, 2 * in_a.len(), false),
        ("fits-with-len", 64, 2 * in_a.len(), false),
        ("too-small", 0, 16, false),
        ("corrupt", 16, 2 * in_a.len(), true),
    ] {
        for (cname, codec, src) in &inputs {
            let pool = TestPool {
                len,
                cap,
                given_ptr: Mutex::new(None),
                puts: Mutex::new(Vec::new()),
            };
            let pool_ref: Option<&dyn DecompressPool> = if cap > 0 { Some(&pool) } else { None };
            if corrupt {
                let mut bad = garbage.clone();
                if *cname == "snappy-xerial" {
                    let mut x = b"\x82SNAPPY\x00\x00\x00\x00\x01\x00\x00\x00\x01".to_vec();
                    x.extend_from_slice(&garbage);
                    bad = x;
                }
                let res = Decompressor.decompress_with_limit(&bad, *codec, usize::MAX, pool_ref);
                assert!(res.is_err(), "{pt_name}/{cname} corrupt must fail");
                let puts = pool.puts.lock().unwrap();
                assert_eq!(puts.len(), 1);
                assert_eq!(puts[0].len(), len);
                assert_eq!(
                    puts[0].as_ptr() as usize,
                    pool.given_ptr.lock().unwrap().unwrap()
                );
                assert!(puts[0].iter().all(|&b| b == 0), "must be zeroed before put");
                continue;
            }
            let got = Decompressor
                .decompress_with_limit(src, *codec, usize::MAX, pool_ref)
                .unwrap();
            assert_eq!(got, in_a, "{pt_name}/{cname}");
            if cap > 0 {
                assert!(pool.puts.lock().unwrap().is_empty());
                let in_pool = got.as_ptr() as usize == pool.given_ptr.lock().unwrap().unwrap();
                assert_eq!(in_pool, cap >= in_a.len(), "{pt_name}/{cname}");
            }
        }
    }
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/compression_test.go::TestDecompressZstdHugeClaim
#[test]
fn test_decompress_zstd_huge_claim() {
    let mut frame = vec![0x28u8, 0xb5, 0x2f, 0xfd, 0xc0, 0x00];
    frame.extend_from_slice(&(8u64 << 30).to_le_bytes());
    let err = Decompressor
        .decompress(&frame, KafkaCompression::Zstd)
        .unwrap_err();
    assert!(
        matches!(
            err.downcast_ref::<CompressionError>(),
            Some(CompressionError::DecompressedSizeExceeded { .. })
        ),
        "expected DecompressedSizeExceeded, got {err:?}"
    );
}

// Upstream: github.com/twmb/franz-go/pkg/kgo/compression_test.go::Test_xerialDecode
#[test]
fn test_xerial_decode() {
    let cases = [
        (
            "Compressed data ok",
            "glNOQVBQWQAAAAABAAAAAQAAAA8NMEhlbGxvLCBXb3JsZCE=",
            Some(b"Hello, World!".as_slice()),
        ),
        (
            "Compressed data without header",
            "/wYAAHNOYVBwWQERAACChVPDSGVsbG8sIFdvcmxkIQ==",
            None,
        ),
        (
            "Compressed data less than minimum length, malformed",
            "glNOQVBQWQAAAAABAAAAAQAAAA==",
            None,
        ),
        (
            "Compressed data not the advertised length",
            "glNOQVBQWQAAAAABAAAAAQAAAA8NMEhlbGxvLCBXb3Js",
            None,
        ),
    ];
    for (name, b64, want) in cases {
        let data = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .unwrap();
        let res = xerial_decode(None, &data, 1 << 20);
        match want {
            Some(exp) => assert_eq!(res.unwrap().as_slice(), exp, "{name}"),
            None => assert!(res.is_err(), "{name} should fail"),
        }
    }
}
