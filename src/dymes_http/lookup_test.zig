//! End-to-end test of single messages fetched by id by many clients at once.
//!
// SPDX-FileCopyrightText: Copyright © 2026 The Dymes project authors
//
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const testing = std.testing;

const common = @import("dymes_common");
const logging = common.logging;
const Ulid = common.ulid.Ulid;

const Client = @import("dymes_client").Client;

const batch_test = @import("batch_test.zig");
const Node = batch_test.Node;

const lookups = 1500;

/// Fetches its own message again and again; its length differs from the other clients' messages.
const Caller = struct {
    node: *Node,
    id: Ulid,
    body: []const u8,
    wrong: usize = 0,
    failed: ?anyerror = null,

    fn run(self: *Caller) void {
        self.fetchAll() catch |e| {
            self.failed = e;
        };
    }

    fn fetchAll(self: *Caller) !void {
        var client = try Client.init(std.heap.smp_allocator, self.node.client_uri);
        defer client.deinit();
        for (0..lookups) |_| {
            const message = try client.queryMessage(self.id) orelse return error.MessageNotFound;
            if (!message.id().equals(self.id) or !std.mem.eql(u8, message.msg_body, self.body)) self.wrong += 1;
        }
    }
};

test "lookup: clients that fetch messages by id at once each get their own" {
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

    var bodies: [8][4096]u8 = undefined;
    var callers: [8]Caller = undefined;
    for (&callers, &bodies, 1..) |*_caller, *_body, n| {
        @memset(_body, 'a' + @as(u8, @intCast(n)));
        const body = _body[0 .. n * 500];
        _caller.* = .{ .node = node, .id = try node.client.appendMessage(body, n, 1, null, null), .body = body };
    }

    var threads: [callers.len]std.Thread = undefined;
    var started: usize = 0;
    {
        defer for (threads[0..started]) |_thread| _thread.join();
        for (&callers, &threads) |*_caller, *_thread| {
            _thread.* = try std.Thread.spawn(.{}, Caller.run, .{_caller});
            started += 1;
        }
    }
    for (callers) |_caller| {
        if (_caller.failed) |e| return e;
        try testing.expectEqual(@as(usize, 0), _caller.wrong);
    }
}
