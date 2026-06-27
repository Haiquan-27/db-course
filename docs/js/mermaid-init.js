// 本地打包的 mermaid 初始化：页面就绪后渲染所有 `.mermaid` 块。
// 与 pymdownx.superfences 的 fence_code_format 输出（<pre class="mermaid">）配合。
(function () {
  function init() {
    if (!window.mermaid) return;
    try {
      window.mermaid.initialize({
        startOnLoad: false,
        theme: 'default',
        securityLevel: 'loose',
        flowchart: { useMaxWidth: true }
      });
      window.mermaid.run({ querySelector: '.mermaid' });
    } catch (e) {
      console.error('[mermaid] init failed:', e);
    }
  }
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
