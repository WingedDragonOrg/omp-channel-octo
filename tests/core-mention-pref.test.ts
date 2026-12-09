import { expect, test } from "bun:test";
import {
  closeCoreHarness,
  createCoreHarness,
  inbound,
  waitForStatus,
} from "./fixtures/core-fakes";

function sentToChat(
  messages: readonly { target: { channelId: string; channelType: number } }[],
  target: { channelId: string; channelType: number },
) {
  return messages.filter(({ target: sentTarget }) =>
    sentTarget.channelId === target.channelId && sentTarget.channelType === target.channelType,
  );
}



test("accepts an unmentioned group message once the server reports 免@", async () => {
  const harness = await createCoreHarness();
  try {
    harness.transport.setGroupMentionPref("group-allowed", { effective: true });
    const message = inbound({
      messageId: "mention-pref-open",
      channelId: "group-allowed",
      channelType: 2,
      text: "run this without mentioning the bot",
    });

    await harness.service.submitInbound(message);
    await waitForStatus(harness.service, message, (status) => status.state === "completed");

    expect(harness.workers.prompts.map((prompt) => prompt.text)).toEqual([
      "run this without mentioning the bot",
    ]);
    expect(harness.transport.mentionPrefCalls).toEqual(["group-allowed"]);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("explicit 免@ denial stays silent and lookup failure prompts only the owner to retry with @", async () => {
  const harness = await createCoreHarness();
  try {
    harness.transport.setGroupMentionPref("group-allowed", { effective: false });
    const closed = inbound({
      messageId: "mention-pref-closed",
      channelId: "group-allowed",
      channelType: 2,
      text: "no mention here",
    });
    await harness.service.submitInbound(closed);
    expect(sentToChat(harness.transport.sent, closed)).toHaveLength(0);

    harness.transport.failGroupMentionPrefWith(new Error("mention preference unavailable"));
    const failed = inbound({
      messageId: "mention-pref-failed",
      channelId: "group-a",
      channelType: 2,
      text: "lookup fails",
    });
    const failureNotice = harness.transport.waitForRemoteText(
      ({ target: sentTarget, text }) =>
        sentTarget.channelId === "group-a"
        && sentTarget.channelType === 2
        && text.includes("免@状态查询失败"),
    );
    await harness.service.submitInbound(failed);
    const notice = await failureNotice;
    expect(notice.text).toContain("@Fixture Bot");
    expect(notice.text).toContain("重新");

    const repeated = inbound({
      messageId: "mention-pref-failed-repeat",
      channelId: "group-a",
      channelType: 2,
      text: "lookup still fails",
    });
    const failedThread = inbound({
      messageId: "mention-pref-failed-thread",
      channelId: "group-a____thread-1",
      channelType: 5,
      text: "lookup still fails in thread",
    });
    const otherMember = inbound({
      messageId: "mention-pref-failure-other-member",
      channelId: "group-b",
      channelType: 2,
      senderId: "other-user",
      text: "member message",
    });
    const unlisted = inbound({
      messageId: "mention-pref-failure-unlisted",
      channelId: "group-denied",
      channelType: 2,
      text: "unlisted owner message",
    });
    await harness.service.submitInbound(repeated);
    await harness.service.submitInbound(failedThread);
    await harness.service.submitInbound(otherMember);
    await harness.service.submitInbound(unlisted);

    expect(harness.transport.mentionPrefCalls).toEqual(["group-allowed", "group-a"]);
    expect(sentToChat(harness.transport.sent, closed)).toHaveLength(0);
    expect(sentToChat(harness.transport.sent, failed)).toHaveLength(1);
    expect(sentToChat(harness.transport.sent, failedThread)).toHaveLength(0);
    expect(sentToChat(harness.transport.sent, otherMember)).toHaveLength(0);
    expect(sentToChat(harness.transport.sent, unlisted)).toHaveLength(0);
    expect(harness.workers.prompts).toHaveLength(0);
  } finally {
    await closeCoreHarness(harness);
  }
});
test("reuses one 免@ decision per group and skips it for a mentioned message", async () => {
  const harness = await createCoreHarness();
  try {
    harness.transport.setGroupMentionPref("group-allowed", { effective: true });
    const first = inbound({
      messageId: "mention-pref-cache-1",
      channelId: "group-allowed",
      channelType: 2,
      text: "first unmentioned",
    });
    const mentioned = inbound({
      messageId: "mention-pref-mentioned",
      channelId: "group-allowed",
      channelType: 2,
      text: "mentioned message",
      mentionedUserIds: [harness.bot.uid],
    });
    const second = inbound({
      messageId: "mention-pref-cache-2",
      channelId: "group-allowed",
      channelType: 2,
      text: "second unmentioned",
    });

    await harness.service.submitInbound(first);
    await harness.service.submitInbound(mentioned);
    await harness.service.submitInbound(second);
    await waitForStatus(harness.service, first, (status) => status.state === "completed");
    await waitForStatus(harness.service, mentioned, (status) => status.state === "completed");
    await waitForStatus(harness.service, second, (status) => status.state === "completed");

    expect(harness.transport.mentionPrefCalls).toEqual(["group-allowed"]);
    expect(harness.workers.prompts).toHaveLength(3);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("never asks for a 免@ decision on a message that is rejected first", async () => {
  const harness = await createCoreHarness();
  try {
    const otherMember = inbound({
      messageId: "mention-pref-other-member",
      channelId: "group-allowed",
      channelType: 2,
      senderId: "other-user",
      text: "other member work",
    });
    const unlistedGroup = inbound({
      messageId: "mention-pref-unlisted",
      channelId: "group-denied",
      channelType: 2,
      text: "unlisted group work",
    });
    const ownerDm = inbound({
      messageId: "mention-pref-dm",
      channelId: "dm-owner",
      channelType: 1,
      text: "direct work",
    });

    await harness.service.submitInbound(otherMember);
    await harness.service.submitInbound(unlistedGroup);
    await harness.service.submitInbound(ownerDm);
    await waitForStatus(harness.service, ownerDm, (status) => status.state === "completed");

    expect(harness.transport.mentionPrefCalls).toHaveLength(0);
    expect(harness.workers.prompts.map((prompt) => prompt.text)).toEqual(["direct work"]);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("the 免@ exemption stays the owner's: an unmentioned member's message never runs", async () => {
  const harness = await createCoreHarness();
  try {
    harness.transport.setGroupMentionPref("group-allowed", { effective: true });
    const owner = inbound({
      messageId: "member-free-owner",
      channelId: "group-allowed",
      channelType: 2,
      text: "owner work",
    });
    const member = inbound({
      messageId: "member-free-member",
      channelId: "group-allowed",
      channelType: 2,
      senderId: "other-user",
      text: "member work",
    });

    await harness.service.submitInbound(owner);
    await harness.service.submitInbound(member);
    await waitForStatus(harness.service, owner, (status) => status.state === "completed");

    expect(harness.workers.prompts.map(({ text }) => text)).toEqual(["owner work"]);
    // Only the owner's message needed the upstream decision; the member's never asks for it.
    expect(harness.transport.mentionPrefCalls).toEqual(["group-allowed"]);
  } finally {
    await closeCoreHarness(harness);
  }
});

test("uses the parent group's 免@ decision inside a thread", async () => {
  const harness = await createCoreHarness();
  try {
    harness.transport.setGroupMentionPref("group-allowed", { effective: true });
    const message = inbound({
      messageId: "mention-pref-thread",
      channelId: "group-allowed____thread-1",
      channelType: 5,
      text: "thread work without a mention",
    });

    await harness.service.submitInbound(message);
    await waitForStatus(harness.service, message, (status) => status.state === "completed");

    expect(harness.transport.mentionPrefCalls).toEqual(["group-allowed"]);
    expect(harness.workers.prompts.map((prompt) => prompt.text)).toEqual([
      "thread work without a mention",
    ]);
  } finally {
    await closeCoreHarness(harness);
  }
});
