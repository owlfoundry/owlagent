// The inner App has an opaque origin. Only this specific frame can request Host operations.
const spec = document.querySelector('#app');
const host = atob(spec.dataset.origin);
const content = new TextDecoder().decode(Uint8Array.from(atob(spec.dataset.html), c => c.charCodeAt(0)));
spec.remove();
const frame = document.createElement('iframe');
frame.sandbox = 'allow-scripts';
frame.title = 'MCP App';
frame.referrerPolicy = 'no-referrer';
window.addEventListener('message', ({ origin, source, data }) => {
  if (source === frame.contentWindow && origin === 'null' && data?.jsonrpc === '2.0') {
    parent.postMessage(data, host);
  } else if (source === parent && origin === host && data?.jsonrpc === '2.0') {
    if (!frame.isConnected) {
      if (data.method !== 'owlagent/sandbox-start') return;
      frame.srcdoc = content;
      document.body.append(frame);
    } else {
      frame.contentWindow.postMessage(data, '*'); // Delivery is pinned to this opaque frame's WindowProxy.
    }
  }
});
// An IPv6 literal cannot be an exact CSP ancestor source. Only the specific
// Host origin that minted this ticket can acknowledge and start the App.
parent.postMessage({ jsonrpc: '2.0', method: 'owlagent/sandbox-ready' }, host);
