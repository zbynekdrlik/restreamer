// #466: what the operator pressed in a room, and the dialogs and alerts the
// page showed. On 16.12.2026 the PP crew "could not press Go live" in a room
// and nothing in the log could say what they pressed or what Studio answered.
//
// Reports through the BINDING as JSON:
//   {k:"press", x, y, tag, text, disabled}  a trusted pointerdown (the viewer's
//                                           own press; a page's synthetic event
//                                           is not one), on the control under it
//   {k:"dialog", text} / {k:"dialog-closed", text}
//                                           a dialog, alert dialog, alert or
//                                           toast became visible / went away
// Never a typed key, never an input's value: a sign-in page has a password.
(() => {
  if (window.__restreamerActivityHooked) return;
  window.__restreamerActivityHooked = true;
  const send = (o) => { try { BINDING(JSON.stringify(o)); } catch (_) {} };
  const clean = (s, n) => String(s || '').replace(/\s+/g, ' ').trim().slice(0, n);
  const CONTROL = /^(BUTTON|A|INPUT|SELECT|TEXTAREA|YTCP-BUTTON|YTCP-ICON-BUTTON|TP-YT-PAPER-ITEM|TP-YT-PAPER-BUTTON|TP-YT-PAPER-ICON-BUTTON|TP-YT-PAPER-TAB|TP-YT-PAPER-RADIO-BUTTON|TP-YT-PAPER-CHECKBOX)$/;
  const ROLE = /^(button|link|menuitem|menuitemradio|menuitemcheckbox|tab|option|checkbox|radio|switch)$/;
  const FIELD = /^(INPUT|TEXTAREA|SELECT)$/;
  const textOf = (el) => {
    const named = el.getAttribute('aria-label') || el.getAttribute('title');
    if (named) return clean(named, 120);
    if (FIELD.test(el.tagName)) return clean(el.getAttribute('placeholder') || el.getAttribute('name') || el.getAttribute('type'), 120);
    return clean(el.innerText || el.textContent, 120);
  };
  const isDisabled = (el) => !!(el.disabled || el.hasAttribute('disabled') || el.getAttribute('aria-disabled') === 'true');

  // Studio's dialogs and toasts live in shadow roots: walk them.
  const DIALOG_ROLE = /^(dialog|alertdialog|alert)$/;
  const DIALOG_TAG = /^(TP-YT-PAPER-DIALOG|YTCP-DIALOG|TP-YT-PAPER-TOAST|YTCP-TOAST)$/;
  const shownNow = (el) => el.getClientRects().length > 0 && getComputedStyle(el).visibility !== 'hidden';
  const collect = (root, out) => {
    const walk = document.createTreeWalker(root, NodeFilter.SHOW_ELEMENT);
    for (let n = walk.nextNode(); n; n = walk.nextNode()) {
      if (n.shadowRoot) collect(n.shadowRoot, out);
      const role = n.getAttribute('role') || '';
      const isDialog = DIALOG_ROLE.test(role) || DIALOG_TAG.test(n.tagName) || (n.tagName === 'DIALOG' && n.open);
      if (isDialog && shownNow(n)) out.push(n);
    }
  };
  let shown = new Set();
  const scan = () => {
    if (document.visibilityState !== 'visible' || !document.body) return;
    const found = [];
    collect(document.body, found);
    const texts = [...new Set(found.map((el) => clean(el.innerText, 300)).filter(Boolean))];
    // A dialog nests its own role=dialog box: report the outermost text only.
    const now = new Set(texts.filter((t) => !texts.some((o) => o !== t && o.includes(t))));
    for (const t of now) if (!shown.has(t)) send({ k: 'dialog', text: t });
    for (const t of shown) if (!now.has(t)) send({ k: 'dialog-closed', text: t });
    shown = now;
  };

  window.addEventListener('pointerdown', (e) => {
    if (!e.isTrusted) return;
    const path = e.composedPath().filter((n) => n instanceof Element);
    const el = path.find((n) => CONTROL.test(n.tagName) || ROLE.test(n.getAttribute('role') || '')) || path[0];
    if (!el) return;
    send({ k: 'press', x: Math.round(e.clientX), y: Math.round(e.clientY), tag: el.tagName.toLowerCase(), text: textOf(el), disabled: isDisabled(el) });
    // What the press opened (an error toast, a confirm dialog).
    setTimeout(scan, 1500);
  }, true);
  setInterval(scan, 3000);
})();
