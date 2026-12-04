//! Base64 utility functions.
//!
// SPDX-FileCopyrightText: Copyright © 2025 The Dymes project authors
//
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const testing = std.testing;
const assert = std.debug.assert;
const builtin = @import("builtin");
const native_os = builtin.os.tag;
const base64 = std.base64;

const base64_codec = base64.url_safe;

/// Base64 Errors
const Error = error{
    /// An invalid argument was passed
    InvalidArgument,
    /// Memory allocation failed
    OutOfMemory,
};

/// The codecs `decode` accepts. The two alphabets differ only in their 62nd and 63rd characters (`-_` and `+/`), so
/// a value valid in both decodes to the same bytes in both.
const decode_codecs = [_]base64.Codecs{ base64.url_safe, base64.standard, base64.url_safe_no_pad, base64.standard_no_pad };

/// Decodes a Base-64 `encoded` value and returns a decoded slice, allocated using `allocator`.
///
/// It's the caller's responsibility to free the decoded slice.
///
/// Accepts the URL-safe alphabet (`-_`, what `encode` writes) and the standard one (`+/`), padded or not: a client
/// that sent standard Base-64 had every body whose encoding holds a `+` or `/` refused.
pub fn decode(allocator: std.mem.Allocator, encoded: []const u8) Error![]const u8 {
    for (decode_codecs) |codec| {
        const size = codec.Decoder.calcSizeForSlice(encoded) catch continue;
        const decoded = allocator.alloc(u8, size) catch return Error.OutOfMemory;
        codec.Decoder.decode(decoded, encoded) catch {
            allocator.free(decoded);
            continue;
        };
        return decoded;
    }
    return Error.InvalidArgument;
}

/// Encodes an `unencoded` value, and returns a Base-64 encoded slice, allocated using `allocator`.
///
/// It's the caller's responsibility to free the encoded slice.
///
/// Note: By default, we use a URL-safe, non-padding codec.
pub fn encode(allocator: std.mem.Allocator, unencoded: []const u8) Error![]const u8 {
    const size = base64_codec.Encoder.calcSize(unencoded.len);
    const encoded = allocator.alloc(u8, size) catch return Error.OutOfMemory;
    errdefer allocator.free(encoded);
    _ = base64_codec.Encoder.encode(encoded, unencoded);
    return encoded;
}

test "encode and decode base64" {
    const allocator = std.testing.allocator;
    std.debug.print("test.base64\n", .{});

    const original: []const u8 = "Payload text";
    std.debug.print("\toriginal={s}\n", .{original});

    const encoded = try encode(allocator, original);
    defer allocator.free(encoded);
    std.debug.print("\tencoded={s}\n", .{encoded});

    const decoded = try decode(allocator, encoded);
    defer allocator.free(decoded);
    std.debug.print("\tdecoded={s}\n", .{decoded});

    try testing.expectEqualSlices(u8, original, decoded);

    if (decode(allocator, "Garbage")) |gigo| {
        std.debug.print("\tgigo={s}\n", .{gigo});
        defer allocator.free(gigo);
    } else |err| {
        try testing.expect(Error.InvalidArgument == err);
    }
}

test "decode: both alphabets, padded or not, any bytes" {
    const allocator = std.testing.allocator;
    // Bytes that are not UTF-8, whose encodings hold the characters the alphabets differ in
    const binary = [_]u8{ 0xbe, 0xbc, 0x16, 0xfe, 0xed, 0x18, 0x00, 0x80, 0xff, 0xfb, 0xef, 0x3f };
    inline for (.{ base64.url_safe, base64.standard, base64.url_safe_no_pad, base64.standard_no_pad }) |codec| {
        inline for (.{ binary[0..], binary[0..11], binary[0..10], "" }) |raw| {
            var buf: [32]u8 = undefined;
            const encoded = codec.Encoder.encode(&buf, raw);
            const decoded = try decode(allocator, encoded);
            defer allocator.free(decoded);
            try testing.expectEqualSlices(u8, raw, decoded);
        }
    }
    // The standard encoding of these bytes holds '+' and '/'
    var std_buf: [32]u8 = undefined;
    const std_encoded = base64.standard.Encoder.encode(&std_buf, &binary);
    try testing.expect(std.mem.indexOfAny(u8, std_encoded, "+/") != null);
    // Mixed alphabets, stray characters and bad lengths are refused
    try testing.expectError(Error.InvalidArgument, decode(allocator, "ab+_"));
    try testing.expectError(Error.InvalidArgument, decode(allocator, "not base64!"));
    try testing.expectError(Error.InvalidArgument, decode(allocator, "a"));
}
