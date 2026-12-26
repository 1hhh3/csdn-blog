'use strict';

hexo.extend.filter.register('after_render:html', (html) => {
  const root = hexo.config.root;
  if (root === '/') return html;

  return html.replace(
    /\b(src|href)="\/(media\/(?:csdn|netty)\/|posts\/|css\/archive\.css")/g,
    (_, attribute, path) => `${attribute}="${root}${path}`
  );
});
