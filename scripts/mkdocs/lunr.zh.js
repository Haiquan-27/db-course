/*!
 * Lunr languages, `Chinese` language
 * https://github.com/MihaiValentin/lunr-languages
 *
 * Copyright 2019, Felix Lian (repairearth)
 * http://www.mozilla.org/MPL/
 *
 * --- db-course 本地补丁 ---
 * 原版用 nodejieba（@node-rs/jieba，native 模块）做中文分词；mkdocs 把这份
 * lunr.zh.js 原样发到浏览器，但浏览器全局分支 factory()(root.lunr) 没传分词器
 * → nodejieba 为 undefined → nodejieba.cut(...) 抛 "Cannot read properties of
 * undefined (reading 'cut')"，站内搜索（Web Worker）整个挂掉。
 * 改用浏览器内置的 Intl.Segmenter（Chrome 87+ / Safari 14.1+ / Firefox 125+）
 * 做中文分词，零依赖、无需打包词典；老浏览器兜底按单字切。
 * 由 .gitlab-ci.yml 的 pages 任务在 mkdocs build 后 cp 覆盖到 public/search/。
 */

;
(function(root, factory) {
  if (typeof define === 'function' && define.amd) {
    define(factory)
  } else if (typeof exports === 'object') {
    module.exports = factory(typeof require === 'function' ? (function(){try{return require('@node-rs/jieba')}catch(e){return null}})() : null)
  } else {
    factory()(root.lunr);
  }
}(this, function(nodejieba) {
  return function(lunr, nodejiebaDictJson) {
    if ('undefined' === typeof lunr) {
      throw new Error('Lunr is not present. Please include / require Lunr before this script.');
    }
    if ('undefined' === typeof lunr.stemmerSupport) {
      throw new Error('Lunr stemmer support is not present. Please include / require Lunr stemmer support before this script.');
    }

    var isLunr2 = lunr.version[0] == "2";

    /* 挑一个可用的中文分词器：优先 Intl.Segmenter（浏览器内置），其次 nodejieba
     * （Node 端 build），最后按单字切（兜底，保证不崩）。 */
    var __segMethod = (typeof Intl !== 'undefined' && typeof Intl.Segmenter === 'function') ? 'intl'
      : (nodejieba && typeof nodejieba.cut === 'function') ? 'nodejieba' : 'char';
    function segmentZh(str) {
      if (__segMethod === 'intl') {
        var out = [];
        var seg = new Intl.Segmenter('zh', { granularity: 'word' });
        for (var piece of seg.segment(str)) {
          if (piece.isWordLike) out.push(piece.segment);
        }
        return out;
      }
      if (nodejieba && typeof nodejieba.cut === 'function') {
        var out2 = [];
        nodejieba.cut(str, true).forEach(function(s) { out2 = out2.concat(s.split(' ')); });
        return out2;
      }
      /* 兜底：单字 */
      return str.split('');
    }

    lunr.zh = function() {
      this.pipeline.reset();
      this.pipeline.add(
        lunr.zh.trimmer,
        lunr.zh.stopWordFilter,
        lunr.zh.stemmer
      );
      if (isLunr2) {
        this.tokenizer = lunr.zh.tokenizer;
      } else {
        if (lunr.tokenizer) {
          lunr.tokenizer = lunr.zh.tokenizer;
        }
        if (this.tokenizerFn) {
          this.tokenizerFn = lunr.zh.tokenizer;
        }
      }
    };

    lunr.zh.tokenizer = function(obj) {
      if (!arguments.length || obj == null || obj == undefined) return []
      if (Array.isArray(obj)) return obj.map(function(t) {
        return isLunr2 ? new lunr.Token(t.toLowerCase()) : t.toLowerCase()
      })

      var str = obj.toString().trim().toLowerCase();
      var tokens = segmentZh(str).filter(function(token) {
        return !!token;
      });

      var fromIndex = 0

      return tokens.map(function(token, index) {
        if (isLunr2) {
          var start = str.indexOf(token, fromIndex)

          var tokenMetadata = {}
          tokenMetadata["position"] = [start, token.length]
          tokenMetadata["index"] = index

          fromIndex = start

          return new lunr.Token(token, tokenMetadata);
        } else {
          return token
        }
      });
    }

    /* lunr trimmer function */
    lunr.zh.wordCharacters = "\\w一-龥";
    lunr.zh.trimmer = lunr.trimmerSupport.generateTrimmer(lunr.zh.wordCharacters);
    lunr.Pipeline.registerFunction(lunr.zh.trimmer, 'trimmer-zh');

    /* lunr stemmer function */
    lunr.zh.stemmer = (function() {
      /* TODO Chinese stemmer  */
      return function(word) {
        return word;
      }
    })();
    lunr.Pipeline.registerFunction(lunr.zh.stemmer, 'stemmer-zh');

    /* lunr stop word filter. see https://www.ranks.nl/stopwords/chinese-stopwords */
    lunr.zh.stopWordFilter = lunr.generateStopWordFilter(
      '的 一 不 在 人 有 是 为 為 以 于 於 上 他 而 后 後 之 来 來 及 了 因 下 可 到 由 这 這 与 與 也 此 但 并 並 个 個 其 已 无 無 小 我 们 們 起 最 再 今 去 好 只 又 或 很 亦 某 把 那 你 乃 它 吧 被 比 别 趁 当 當 从 從 得 打 凡 儿 兒 尔 爾 该 該 各 给 給 跟 和 何 还 還 即 几 幾 既 看 据 據 距 靠 啦 另 么 麽 每 嘛 拿 哪 您 凭 憑 且 却 卻 让 讓 仍 啥 如 若 使 谁 誰 虽 雖 随 隨 同 所 她 哇 嗡 往 些 向 沿 哟 喲 用 咱 则 則 怎 曾 至 致 着 著 诸 諸 自'.split(' '));
    lunr.Pipeline.registerFunction(lunr.zh.stopWordFilter, 'stopWordFilter-zh');

    /* 查询侧也走中文分词：lunr 2.x 的 index.search(str) 用 QueryLexer 按
     * separator（空白/连字符）切 query，不会对中文分词，导致 "人群包" 这种
     * 多字短语整串当一个 term 去精确匹配，命中不了已分词的索引（索引里有
     * "人群"/"包"，没有 "人群包"）。这里包一层 search：含中文的 query 先用
     * zh 分词再空格拼接（lunr 多 term 默认 OR），英文 query 原样透传。 */
    if (!lunr.Index.prototype.__zhPatched) {
      var _origSearch = lunr.Index.prototype.search;
      lunr.Index.prototype.__zhPatched = true;
      lunr.Index.prototype.search = function (query) {
        if (typeof query === 'string' && /[一-龥]/.test(query)) {
          var terms = lunr.zh.tokenizer(query).map(function (t) { return t.toString() });
          if (terms.length > 1) query = terms.join(' ');
        }
        return _origSearch.apply(this, arguments);
      };
    }
  };
}))
