// SPDX-License-Identifier: Apache-2.0
// Preserve the current page path and hash fragment when switching between / (en) and /ja/ (ja).
function updateLanguageLinks() {
  const path = window.location.pathname;
  const hash = window.location.hash || "";
  const isJa = path === "/ja" || path.startsWith("/ja/");
  const relPath = isJa ? path.replace(/^\/ja/, "") || "/" : path;
  const normalizedPath = relPath.startsWith("/") ? relPath : `/${relPath}`;

  document.querySelectorAll("a.md-select__link[hreflang]").forEach((link) => {
    const lang = link.getAttribute("hreflang");
    if (lang === "ja") {
      link.setAttribute("href", `/ja${normalizedPath}${hash}`);
    } else if (lang === "en") {
      link.setAttribute("href", `${normalizedPath}${hash}`);
    }
  });
}

document.addEventListener("DOMContentLoaded", updateLanguageLinks);
window.addEventListener("hashchange", updateLanguageLinks);
window.addEventListener("popstate", updateLanguageLinks);
