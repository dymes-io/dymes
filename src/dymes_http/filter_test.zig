//! End-to-end test of a cursor's header filter: it holds after the request that opened the cursor is over.
//!
// SPDX-FileCopyrightText: Copyright © 2027 The Dymes project authors
//
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const testing = std.testing;

const common = @import("dymes_common");
const logging = common.logging;
const Ulid = common.ulid.Ulid;

const ClientQueryDto = @import("dymes_client").ClientQueryDto;

const batch_test = @import("batch_test.zig");
const Node = batch_test.Node;

const channel: u128 = 5;

/// Sends one request on a connection that is kept alive, and reads its whole reply into `buffer`.
fn exchange(stream: std.net.Stream, method: []const u8, path: []const u8, body: []const u8, buffer: []u8) ![]const u8 {
    var head_buffer: [256]u8 = undefined;
    const head = try std.fmt.bufPrint(&head_buffer, "{s} {s} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {d}\r\n\r\n", .{ method, path, body.len });
    try stream.writeAll(head);
    try stream.writeAll(body);

    var len: usize = 0;
    while (true) {
        if (len == buffer.len) return error.TestUnexpectedResult;
        const got = try std.posix.read(stream.handle, buffer[len..]);
        if (got == 0) return error.TestUnexpectedResult;
        len += got;
        if (isWhole(buffer[0..len])) return buffer[0..len];
    }
}

fn isWhole(reply: []const u8) bool {
    const head_len = (std.mem.indexOf(u8, reply, "\r\n\r\n") orelse return false) + 4;
    const name = "\r\ncontent-length: ";
    if (std.ascii.indexOfIgnoreCase(reply[0..head_len], name)) |_at| {
        const digits = reply[_at + name.len .. head_len];
        const end = std.mem.indexOfScalar(u8, digits, '\r') orelse return false;
        const body_len = std.fmt.parseUnsigned(usize, digits[0..end], 10) catch return false;
        return reply.len >= head_len + body_len;
    }
    return std.mem.endsWith(u8, reply, "\r\n0\r\n\r\n");
}

test "filter: a cursor's header filter holds when the next request on its connection is a batch append" {
    const allocator = testing.allocator;
    const prev_level = logging.default_logging_filter_level;
    defer logging.default_logging_filter_level = prev_level;
    const log_buffer = try allocator.alloc(u8, 2048);
    defer allocator.free(log_buffer);
    var stderr_writer = try batch_test.quietLogging(log_buffer);
    try logging.init(allocator, &stderr_writer);
    defer logging.deinit();

    const node = try Node.start(allocator);
    defer node.stop();

    var kv = std.StringArrayHashMap([]const u8).init(allocator);
    defer kv.deinit();
    try kv.put("colour", "green");
    var ids: [3]Ulid = undefined;
    for (&ids) |*_id| _id.* = try node.client.appendMessage("wanted", channel, 1, kv, null);

    const uri = try std.Uri.parse(node.client_uri);
    const stream = try std.net.tcpConnectToHost(allocator, "127.0.0.1", uri.port.?);
    defer stream.close();
    // A reply that never ends fails the test instead of hanging it
    const timeout: std.posix.timeval = .{ .sec = 20, .usec = 0 };
    try std.posix.setsockopt(stream.handle, std.posix.SOL.SOCKET, std.posix.SO.RCVTIMEO, std.mem.asBytes(&timeout));
    const buffer = try allocator.alloc(u8, 64 * 1024);
    defer allocator.free(buffer);

    const from = ids[0].encode();
    const to = ids[ids.len - 1].encode();
    const query: ClientQueryDto = .{
        .query_dto = .{ .query_channel = .{ .channel_id = channel, .range_start = &from, .range_end = &to } },
        .filters = &.{.{ .kv_filter = .{ .eql = .{ .key = "colour", .value = "green" } } }},
    };
    const json_query = try std.json.Stringify.valueAlloc(allocator, query, .{});
    defer allocator.free(json_query);
    const opened = try exchange(stream, "POST", "/api/v1/cursors", json_query, buffer);
    try testing.expect(std.mem.startsWith(u8, opened, "HTTP/1.1 201"));
    const cursor_id = opened[std.mem.indexOf(u8, opened, "\r\n\r\n").? + 4 ..];
    const page_path = try std.fmt.allocPrint(allocator, "/api/v1/cursors/0x{s}?batch_size=16", .{cursor_id});
    defer allocator.free(page_path);

    // Longer than the query, and sent where the node read the query
    const batch = "{\"messages\":[{\"channel\":6,\"routing\":1,\"encoded_msg_body\":\"" ++ "A" ** 2000 ++ "\"}]}";
    const appended = try exchange(stream, "POST", "/api/v1/messages/batch", batch, buffer);
    try testing.expect(std.mem.startsWith(u8, appended, "HTTP/1.1 201"));

    const page = try exchange(stream, "GET", page_path, "", buffer);
    try testing.expect(std.mem.startsWith(u8, page, "HTTP/1.1 200"));
    try testing.expectEqual(ids.len, std.mem.count(u8, page, "wanted"));
}
