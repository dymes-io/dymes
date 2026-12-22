//! End-to-end tests of what a stopping node answers: never a reply that reads as the end of the results.
//!
// SPDX-FileCopyrightText: Copyright © 2026 The Dymes project authors
//
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const testing = std.testing;

const common = @import("dymes_common");
const logging = common.logging;
const Ulid = common.ulid.Ulid;

const dymes_engine = @import("dymes_engine");
const Engine = dymes_engine.Engine;
const ClientQueryDto = @import("dymes_client").ClientQueryDto;

const batch_test = @import("batch_test.zig");
const Node = batch_test.Node;

const channel: u128 = 5;
const cursors_path = "/api/v1/cursors";

/// As Server.deinit starts: the flag is up, and the server still takes requests.
fn startStopping(node: *Node) void {
    @atomicStore(bool, &node.server.shared_ctx.stopping_flag, true, .monotonic);
}

fn statusOf(node: *Node, method: std.http.Method, path: []const u8, payload: ?[]const u8) !std.http.Status {
    const url = try std.mem.concat(node.allocator, u8, &.{ node.client_uri, path });
    defer node.allocator.free(url);
    var http_client: std.http.Client = .{ .allocator = node.allocator };
    defer http_client.deinit();
    const result = try http_client.fetch(.{ .method = method, .location = .{ .url = url }, .payload = payload });
    return result.status;
}

test "stopping: every request is refused with 503, the next page of an open cursor too" {
    const allocator = testing.allocator;
    const prev_level = logging.default_logging_filter_level;
    defer logging.default_logging_filter_level = prev_level;
    const buffer = try allocator.alloc(u8, 2048);
    defer allocator.free(buffer);
    var stderr_writer = try batch_test.quietLogging(buffer);
    try logging.init(allocator, &stderr_writer);
    defer logging.deinit();

    const node = try Node.start(allocator);
    defer node.stop();

    var ids: [5]Ulid = undefined;
    for (&ids) |*_id| _id.* = try node.client.appendMessage("m", channel, 1, null, null);

    const from = ids[0].encode();
    const to = ids[ids.len - 1].encode();
    const query: ClientQueryDto = .{
        .query_dto = .{ .query_channel = .{ .channel_id = channel, .range_start = &from, .range_end = &to } },
        .filters = &.{},
    };
    const cursor = try node.client.openCursor(query, .{ .batch_size = 2 }) orelse return error.TestUnexpectedResult;
    defer cursor.close();
    for (ids[0..2]) |_id| {
        const message = try cursor.next() orelse return error.TestUnexpectedResult;
        try testing.expect(message.id().equals(_id));
    }

    startStopping(node);

    // Three messages are left: an error, not the end (null)
    try testing.expectError(error.ClientFailure, cursor.next());

    const cursor_path = try std.fmt.allocPrint(allocator, cursors_path ++ "/0x{x}", .{cursor.cursor_id});
    defer allocator.free(cursor_path);
    const message_path = try std.mem.concat(allocator, u8, &.{ "/api/v1/messages/", &from });
    defer allocator.free(message_path);
    const json_query = try std.json.Stringify.valueAlloc(allocator, query, .{});
    defer allocator.free(json_query);

    const refused = std.http.Status.service_unavailable;
    try testing.expectEqual(refused, try statusOf(node, .GET, cursor_path, null));
    try testing.expectEqual(refused, try statusOf(node, .POST, cursors_path, json_query));
    try testing.expectEqual(refused, try statusOf(node, .DELETE, cursor_path, null));
    try testing.expectEqual(refused, try statusOf(node, .GET, message_path, null));
    try testing.expectEqual(refused, try statusOf(node, .POST, "/api/v1/messages", "{\"channel\":5,\"routing\":1,\"kv_entries\":[],\"encoded_msg_body\":\"aGk=\"}"));
    try testing.expectEqual(@as(u64, ids.len), node.engine_metrics.engine_appends_ok.get());
}

test "stopping: a page given up part-way does not end like a complete one" {
    const allocator = testing.allocator;
    const prev_level = logging.default_logging_filter_level;
    defer logging.default_logging_filter_level = prev_level;
    const buffer = try allocator.alloc(u8, 2048);
    defer allocator.free(buffer);
    var stderr_writer = try batch_test.quietLogging(buffer);
    try logging.init(allocator, &stderr_writer);
    defer logging.deinit();

    const node = try Node.start(allocator);
    defer node.stop();

    // 15 MiB that match, more than the sockets hold: the node is still sending them when the stop starts. Then
    // enough that don't match for the traversal to notice the stop, and one more that does.
    const large = try allocator.alloc(u8, 2 * 1024 * 1024 - 1024);
    defer allocator.free(large);
    @memset(large, 'x');
    const first = try node.client.appendMessage(large, channel, 1, null, null);
    for (0..7) |_| _ = try node.client.appendMessage(large, channel, 1, null, null);
    const others = try allocator.alloc(Engine.BatchEntry, 1000);
    defer allocator.free(others);
    for (others) |*_entry| _entry.* = .{ .channel = channel, .routing = 2, .body = "other", .options = .{} };
    const other_ids = try allocator.alloc(Ulid, others.len);
    defer allocator.free(other_ids);
    for (0..3) |_| {
        var written: usize = 0;
        try node.engine.appendBatch(others, other_ids, &written);
    }
    const last = try node.client.appendMessage("last", channel, 1, null, null);

    const from = first.encode();
    const to = last.encode();
    const cursor = try node.client.openCursor(.{
        .query_dto = .{ .query_channel = .{ .channel_id = channel, .range_start = &from, .range_end = &to } },
        .filters = &.{.{ .routing_filter = .{ .variant = .narrowing, .routing_mask = 0xff, .routing_cmp = 1 } }},
    }, .{ .batch_size = 1 }) orelse return error.TestUnexpectedResult;
    defer cursor.close();

    const uri = try std.Uri.parse(node.client_uri);
    const stream = try std.net.tcpConnectToHost(allocator, "127.0.0.1", uri.port.?);
    defer stream.close();
    // A connection neither ended nor closed fails the test instead of hanging it
    const timeout: std.posix.timeval = .{ .sec = 20, .usec = 0 };
    try std.posix.setsockopt(stream.handle, std.posix.SOL.SOCKET, std.posix.SO.RCVTIMEO, std.mem.asBytes(&timeout));
    const request = try std.fmt.allocPrint(allocator, "GET " ++ cursors_path ++ "/0x{x}?batch_size=64 HTTP/1.1\r\nHost: localhost\r\n\r\n", .{cursor.cursor_id});
    defer allocator.free(request);
    try stream.writeAll(request);

    const end_of_reply = "\r\n0\r\n\r\n";
    var reply: std.ArrayList(u8) = .empty;
    defer reply.deinit(allocator);
    const part = try allocator.alloc(u8, 64 * 1024);
    defer allocator.free(part);
    while (true) {
        const got = try std.posix.read(stream.handle, part);
        if (got == 0) break;
        if (reply.items.len == 0) startStopping(node);
        try reply.appendSlice(allocator, part[0..got]);
        // The connection is kept alive, so a reply that ends properly leaves it open
        try testing.expect(!std.mem.endsWith(u8, reply.items, end_of_reply));
    }
    try testing.expect(std.mem.startsWith(u8, reply.items, "HTTP/1.1 200"));
    try testing.expect(reply.items.len > 8 * large.len);
}
