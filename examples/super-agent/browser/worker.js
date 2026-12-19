// No content script, page scraping, stored keys or automatic sends.
chrome.runtime.onInstalled.addListener(() => {
  chrome.contextMenus.create({
    id: "explain", title: "Send selection to CueMesh for explanation", contexts: ["selection"]
  });
});

chrome.contextMenus.onClicked.addListener(async (info, tab) => {
  if (info.menuItemId !== "explain" || !info.selectionText || info.frameId) return;
  const [{documentId, result: endpoint}] = await chrome.scripting.executeScript({
    target: {tabId: tab.id},
    func: () => prompt("CueMesh endpoint key for this selection only")
  });
  if (!endpoint || !documentId) return;
  const base = "http://127.0.0.1:7474/api/v1/super-agent";
  const headers = {Authorization: "CueMeshEndpoint " + endpoint, "Content-Type": "application/json"};
  let answer = "CueMesh request failed";
  try {
    const response = await fetch(base + "/turns", {
      method: "POST", headers, redirect: "error", credentials: "omit",
      body: JSON.stringify({event_id: crypto.randomUUID(), action: {
        kind: "chat", text: "Explain this selection briefly.", selection: info.selectionText
      }})
    });
    if (response.ok) answer = (await response.json()).result.text;
  } finally {
    await chrome.scripting.executeScript({
      target: {tabId: tab.id, documentIds: [documentId]},
      func: text => alert(text), args: [answer]
    });
  }
});
