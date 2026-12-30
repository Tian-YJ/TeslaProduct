import { readFileSync } from 'node:fs';
import { registerHooks } from 'node:module';
import ts from 'typescript';

process.env.NODE_ENV ||= 'production';

const sourceRoot = new URL('../src/', import.meta.url).href;
const testRoot = new URL('./', import.meta.url).href;

registerHooks({
  load(url, context, nextLoad) {
    if (url.startsWith(sourceRoot) && url.endsWith('.module.css')) {
      const css = readFileSync(new URL(url), 'utf8');
      const classNames = Array.from(css.matchAll(/\.([a-zA-Z_][\w-]*)\s*(?:[,{])/g), match => match[1]);
      const classes = Object.fromEntries(classNames.map(name => [name, name]));
      return { shortCircuit: true, format: 'module', source: 'export default ' + JSON.stringify(classes) };
    }
    if ((url.startsWith(sourceRoot) || url.startsWith(testRoot)) && url.endsWith('.js')) {
      const source = readFileSync(new URL(url), 'utf8');
      const { outputText } = ts.transpileModule(source, {
        fileName: new URL(url).pathname,
        compilerOptions: { allowJs: true, module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.ReactJSX },
      });
      return { shortCircuit: true, format: 'module', source: outputText };
    }
    return nextLoad(url, context);
  },
});
