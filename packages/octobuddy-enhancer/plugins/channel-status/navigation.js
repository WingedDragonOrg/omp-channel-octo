(() => {
  if (window.__octobuddyStatusNavigation) return;

  let active = true;
  let timer;
  let bootstrapIdentity = null;
  let messageNavigationStarted = false;
  let messageSessionSeen = false;
  let previousType;
  let previousId;
  let published = false;
  let removeBootstrapListener;

  function normalizeChat(channel) {
    const channelType = channel?.type;
    const channelId = channel?.id;
    if (![1, 2, 5].includes(channelType) || typeof channelId !== "string" || !channelId) return null;
    return { channelType, channelId };
  }

  function findMessageSession() {
    const panes = document.querySelectorAll(".client-message-pane");
    if (panes.length !== 1) return null;
    const root = panes[0];
    const fiberKey = Object.getOwnPropertyNames(root).find(key => key.startsWith("__reactFiber$"));
    let fiber = fiberKey ? root[fiberKey] : null;
    while (fiber && typeof fiber === "object") {
      const props = fiber.memoizedProps ?? fiber.pendingProps;
      const message = props?.sessions?.message;
      if (typeof message?.getNavigationSnapshot === "function") return message;
      fiber = fiber.return;
    }
    return null;
  }

  function currentChat() {
    const message = findMessageSession();
    if (message) {
      messageSessionSeen = true;
      try {
        const snapshot = message.getNavigationSnapshot();
        if (snapshot?.pendingSelection || snapshot?.exitPreparing) {
          messageNavigationStarted = true;
          return null;
        }
        if (snapshot?.selected) messageNavigationStarted = true;
        const chat = normalizeChat(snapshot?.selected);
        if (chat) return chat;
        if (messageNavigationStarted) return null;
        return bootstrapIdentity;
      } catch {
        return null;
      }
    }
    if (messageSessionSeen || document.querySelectorAll(".client-message-pane").length !== 1) return null;
    return bootstrapIdentity;
  }

  function publish(force = false) {
    const chat = currentChat();
    const channelType = chat?.channelType ?? null;
    const channelId = chat?.channelId ?? null;
    if (!force && published && channelType === previousType && channelId === previousId) return;
    previousType = channelType;
    previousId = channelId;
    published = true;
    window.postMessage({ type: "octobuddy-enhancer:chat", channelType, channelId }, "*");
  }

  function updateBootstrap(value) {
    const bootstrap = value?.ok === true ? value.value : value;
    bootstrapIdentity = normalizeChat(bootstrap?.channel);
    publish();
  }

  function onMessage(event) {
    if (event.source === window && event.data?.type === "octobuddy-enhancer:chat-request") publish(true);
  }

  function start() {
    const api = window.conversationWindowApi;
    if (api) {
      if (typeof api.onBootstrap === "function") {
        const dispose = api.onBootstrap(value => {
          if (active) updateBootstrap(value);
        });
        if (typeof dispose === "function") removeBootstrapListener = dispose;
      }
      if (typeof api.getBootstrap === "function") {
        Promise.resolve().then(() => api.getBootstrap()).then(result => {
          if (active) updateBootstrap(result);
        }).catch(() => {});
      }
    }
    publish();
    timer = window.setInterval(publish, 250);
  }

  const observer = {
    getCurrentChat() {
      return currentChat();
    },
    dispose() {
      active = false;
      window.clearInterval(timer);
      removeBootstrapListener?.();
      window.removeEventListener("message", onMessage);
      if (window.__octobuddyStatusNavigation === observer) delete window.__octobuddyStatusNavigation;
    },
  };
  window.__octobuddyStatusNavigation = observer;
  window.addEventListener("message", onMessage);
  start();
})();
