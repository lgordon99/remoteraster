(() => {
  document.documentElement.classList.add("js");

  // Menu on narrow screens
  const toggle = document.querySelector(".nav-toggle");
  const panel = document.querySelector(".nav-panel");

  if (toggle && panel) {
    toggle.addEventListener("click", () => {
      const open = panel.classList.toggle("is-open");
      toggle.setAttribute("aria-expanded", open ? "true" : "false");
    });

    panel.querySelectorAll("a").forEach((link) => {
      link.addEventListener("click", () => {
        panel.classList.remove("is-open");
        toggle.setAttribute("aria-expanded", "false");
      });
    });
  }

  // Tabs: each menu item shows only its section; any other address (the logo's #top, or none) shows the home page.
  // Other in-page links, like the skip link's #main, leave the current tab as it is.
  const pages = Array.from(document.querySelectorAll("[data-page]"));
  const tabLinks = Array.from(document.querySelectorAll(".nav-links a"));

  function showTab() {
    const id = location.hash.slice(1);
    const page = pages.find((section) => section.id === id);

    if (id && id !== "top" && !page) {
      return;
    }

    pages.forEach((section) => section.classList.toggle("is-current", section === page));
    document.documentElement.classList.toggle("on-page", Boolean(page));
    tabLinks.forEach((link) => {
      if (page && link.getAttribute("href") === `#${page.id}`) {
        link.setAttribute("aria-current", "page");
      } else {
        link.removeAttribute("aria-current");
      }
    });
    window.scrollTo({ top: 0, behavior: "instant" });
  }

  showTab();
  window.addEventListener("hashchange", showTab);

  // Copy buttons on code blocks and the citation
  const copyIcon =
    '<svg class="copy-icon" viewBox="0 0 24 24" aria-hidden="true" focusable="false">' +
    '<path class="copy-icon-clone" d="M8 7a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2h-9a2 2 0 0 1-2-2V7zm-3 3a2 2 0 0 0-2 2v9a2 2 0 0 0 2 2h9a2 2 0 0 0 2-2"/>' +
    '<path class="copy-icon-check" d="M5.5 12.5l3 3 6.5-7"/>' +
    "</svg>";

  function attachCopyButton(target, { wrapClass, label, getText }) {
    const wrap = document.createElement("div");
    wrap.className = wrapClass;
    target.parentNode.insertBefore(wrap, target);
    wrap.appendChild(target);

    const button = document.createElement("button");
    button.type = "button";
    button.className = "copy-btn";
    button.setAttribute("aria-label", label);
    button.innerHTML = copyIcon;
    wrap.appendChild(button);

    button.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(getText(target));
      } catch {
        const range = document.createRange();
        range.selectNodeContents(target);
        const selection = window.getSelection();
        selection.removeAllRanges();
        selection.addRange(range);
        document.execCommand("copy");
        selection.removeAllRanges();
      }

      button.classList.add("is-copied");
      button.setAttribute("aria-label", "Copied");
      window.setTimeout(() => {
        button.classList.remove("is-copied");
        button.setAttribute("aria-label", label);
      }, 1600);
    });
  }

  document.querySelectorAll("pre.code-block").forEach((pre) => {
    attachCopyButton(pre, { wrapClass: "code-block-wrap", label: "Copy code", getText: (el) => el.textContent ?? "" });
  });

  document.querySelectorAll("p.cite").forEach((cite) => {
    attachCopyButton(cite, {
      wrapClass: "cite-wrap",
      label: "Copy citation",
      getText: (el) => {
        const clone = el.cloneNode(true);
        clone.querySelectorAll("a[href]").forEach((a) => a.replaceWith(document.createTextNode(a.href)));
        return (clone.textContent ?? "").replace(/\s+/g, " ").trim();
      },
    });
  });

  // Cards fade in as they scroll into view
  const reveal = document.querySelectorAll(".feature, .flow-step, .step, .tile-diagram");

  if (!("IntersectionObserver" in window)) {
    reveal.forEach((el) => el.classList.add("is-visible"));
    return;
  }

  const observer = new IntersectionObserver(
    (entries) => {
      entries.forEach((entry) => {
        if (entry.isIntersecting) {
          entry.target.classList.add("is-visible");
          observer.unobserve(entry.target);
        }
      });
    },
    { threshold: 0.15, rootMargin: "0px 0px -40px 0px" }
  );

  reveal.forEach((el, i) => {
    el.style.transitionDelay = `${(i % 3) * 80}ms`;
    observer.observe(el);
  });
})();
