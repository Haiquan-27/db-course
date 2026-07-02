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
      // 把 run() 推迟到下一个宏任务再调用：mermaid 10 的图表探测器是惰性注册的，
      // initialize() 后同步紧跟 run() 会与之竞态，detectType 拿不到类型就抛
      // "No diagram type detected"（页面表现为 "Syntax error in text"）。配合
      // mkdocs.yml 里的 fence_div_format（输出 <div class="mermaid">，不被
      // highlight.js 改写），任何加载时序下 mermaid 都能读到干净源码。
      setTimeout(function () {
        window.mermaid.run({ querySelector: '.mermaid' }).catch(function (e) {
          console.error('[mermaid] run failed:', e);
        });
      }, 0);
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
