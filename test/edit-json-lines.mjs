import { readFile, writeFile } from 'node:fs/promises';

export async function editJsonLines(path, edit, { trimEnd = false, stringify = JSON.stringify } = {}) {
  const contents = await readFile(path, 'utf8');
  const lines = (trimEnd ? contents.trimEnd() : contents.trim()).split('\n').map(JSON.parse);
  edit(lines);
  await writeFile(path, `${lines.map(stringify).join('\n')}\n`);
}
