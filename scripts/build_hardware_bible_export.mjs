import { copyFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");
const exportDir = path.join(rootDir, "exports");
const projectOasisDir = path.join(rootDir, "Project-Oasis");
const projectDocumentationExportDir = path.join(projectOasisDir, "Documentation", "Exports");
const projectDocumentationSourceDir = path.join(projectOasisDir, "Documentation", "Source");
const projectWebsiteDir = path.join(projectOasisDir, "Website");
const projectWebsiteAssetDir = path.join(projectWebsiteDir, "assets", "product_renders");
const projectDesignRenderDir = path.join(projectOasisDir, "Design", "Renders");
const productRenderFiles = [
  "product_family_placeholder.svg",
  "obasket_master_pack_cover.svg",
  "obasket_master_pack_board.svg",
  "obasket_lite_annotated.svg",
];

const sources = [
  { file: "docs/project_oasis/01_cover.md", title: "Cover", type: "markdown" },
  { file: "docs/project_oasis/02_executive_summary.md", title: "Executive Summary", type: "markdown" },
  { file: "docs/project_oasis/03_product_family.md", title: "Product Family", type: "markdown" },
  { file: "docs/project_oasis/04_industrial_design.md", title: "Industrial Design", type: "markdown" },
  { file: "docs/project_oasis/05_engineering.md", title: "Engineering", type: "markdown" },
  { file: "docs/project_oasis/06_pcb.md", title: "PCB", type: "markdown" },
  { file: "docs/project_oasis/07_electronics.md", title: "Electronics", type: "markdown" },
  { file: "docs/project_oasis/08_manufacturing.md", title: "Manufacturing", type: "markdown" },
  { file: "docs/project_oasis/09_assembly.md", title: "Assembly", type: "markdown" },
  { file: "docs/project_oasis/10_packaging.md", title: "Packaging", type: "markdown" },
  { file: "docs/project_oasis/11_factory_requirements.md", title: "Factory Requirements", type: "markdown" },
  { file: "docs/project_oasis/12_bom.md", title: "BOM", type: "markdown" },
  { file: "docs/project_oasis/13_cost_analysis.md", title: "Cost Analysis", type: "markdown" },
  { file: "docs/project_oasis/14_quality_control.md", title: "Quality Control", type: "markdown" },
  { file: "docs/project_oasis/15_shipping.md", title: "Shipping", type: "markdown" },
  { file: "docs/project_oasis/16_warranty.md", title: "Warranty", type: "markdown" },
  { file: "docs/project_oasis/17_churpay_software.md", title: "ChurPay Software", type: "markdown" },
  { file: "docs/project_oasis/18_investor_deck.md", title: "Investor Deck", type: "markdown" },
];

const generatedAt = new Date().toISOString();
const mdOut = path.join(exportDir, "project_oasis_hardware_design_bible_v1_pdf_ready.md");
const htmlOut = path.join(exportDir, "project_oasis_hardware_design_bible_v1_pdf_ready.html");

function readSource(source) {
  const absPath = path.join(rootDir, source.file);
  if (!existsSync(absPath)) {
    throw new Error(`Missing source: ${source.file}`);
  }
  return readFileSync(absPath, "utf8").trimEnd();
}

function exportRelativePath(sourceFile, linkTarget) {
  const target = String(linkTarget || "").trim();
  if (!target || target.startsWith("#") || target.startsWith("/") || /^[a-z]+:/i.test(target)) {
    return target;
  }
  const sourceDir = path.dirname(path.join(rootDir, sourceFile));
  const resolved = path.resolve(sourceDir, target);
  return path.relative(exportDir, resolved).split(path.sep).join("/");
}

function rewriteMarkdownImageLinks(content, sourceFile) {
  return content.replace(/(!\[[^\]]*\]\()([^)]+)(\))/g, (_match, before, target, after) => {
    return `${before}${exportRelativePath(sourceFile, target)}${after}`;
  });
}

function blockFor(source, index) {
  const content = readSource(source);
  const titleLine = `# ${index + 1}. ${source.title}`;
  const sourceLine = `_Source: \`${source.file}\`_`;

  if (source.type === "mermaid") {
    return `${titleLine}\n\n${sourceLine}\n\n\`\`\`mermaid\n${content}\n\`\`\`\n`;
  }

  if (source.type === "csv") {
    return `${titleLine}\n\n${sourceLine}\n\n\`\`\`csv\n${content}\n\`\`\`\n`;
  }

  if (source.type === "image") {
    return `${titleLine}\n\n${sourceLine}\n\n![${source.title}](../${source.file})\n`;
  }

  return `${titleLine}\n\n${sourceLine}\n\n${rewriteMarkdownImageLinks(content, source.file)}\n`;
}

function buildMarkdown() {
  const toc = sources
    .map((source, index) => `${index + 1}. ${source.title} - \`${source.file}\``)
    .join("\n");

  const sections = sources
    .map((source, index) => `<div class="page-break"></div>\n\n${blockFor(source, index)}`)
    .join("\n");

  return `---\ntitle: Project Oasis Hardware Design Bible v1.0\nauthor: ChurPay\nstatus: PDF-ready export\ngenerated: ${generatedAt}\n---\n\n<style>\n@page { size: A4; margin: 18mm; }\nbody { font-family: Arial, sans-serif; line-height: 1.45; color: #111; }\nh1, h2, h3 { page-break-after: avoid; }\ntable { width: 100%; border-collapse: collapse; font-size: 0.9em; }\nth, td { border: 1px solid #d7dddc; padding: 6px 8px; vertical-align: top; }\nth { background: #eef7f5; }\ncode, pre { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }\npre { white-space: pre-wrap; background: #f6f8f7; border: 1px solid #d7dddc; padding: 12px; border-radius: 6px; }\n.page-break { page-break-before: always; break-before: page; }\n</style>\n\n# Project Oasis Hardware Design Bible v1.0\n\nChurPay hardware ecosystem\n\nGenerated: ${generatedAt}\n\n## Table Of Contents\n\n${toc}\n\n${sections}\n`;
}

function escapeHtml(value) {
  return String(value)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function inlineMarkdown(value) {
  let escaped = escapeHtml(value);
  escaped = escaped.replace(/!\[([^\]]*)\]\(([^)]+)\)/g, '<img src="$2" alt="$1">');
  escaped = escaped.replace(/`([^`]+)`/g, "<code>$1</code>");
  escaped = escaped.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
  escaped = escaped.replace(/\[([^\]]+)\]\(([^)]+)\)/g, '<a href="$2">$1</a>');
  return escaped;
}

function renderTable(lines) {
  const rows = lines
    .filter((line) => !/^\s*\|?\s*:?-{3,}:?\s*(\|\s*:?-{3,}:?\s*)+\|?\s*$/.test(line))
    .map((line) =>
      line
        .trim()
        .replace(/^\|/, "")
        .replace(/\|$/, "")
        .split("|")
        .map((cell) => inlineMarkdown(cell.trim()))
    );

  if (!rows.length) return "";
  const [header, ...body] = rows;
  return `<table><thead><tr>${header.map((cell) => `<th>${cell}</th>`).join("")}</tr></thead><tbody>${body
    .map((row) => `<tr>${row.map((cell) => `<td>${cell}</td>`).join("")}</tr>`)
    .join("")}</tbody></table>`;
}

function markdownToHtml(markdown) {
  const lines = markdown.split(/\r?\n/);
  const html = [];
  let i = 0;

  while (i < lines.length) {
    const line = lines[i];

    if (!line.trim() || line.trim() === "---" || line.trim().startsWith("title:") || line.trim().startsWith("author:") || line.trim().startsWith("status:") || line.trim().startsWith("generated:")) {
      i += 1;
      continue;
    }

    if (line.trim().startsWith("<style>")) {
      while (i < lines.length && !lines[i].trim().endsWith("</style>")) i += 1;
      i += 1;
      continue;
    }

    if (line.trim() === '<div class="page-break"></div>') {
      html.push('<div class="page-break"></div>');
      i += 1;
      continue;
    }

    const codeFence = line.match(/^```(\w+)?/);
    if (codeFence) {
      const lang = codeFence[1] || "";
      const code = [];
      i += 1;
      while (i < lines.length && !lines[i].startsWith("```")) {
        code.push(lines[i]);
        i += 1;
      }
      i += 1;
      if (lang === "mermaid") {
        html.push(`<pre class="mermaid">${escapeHtml(code.join("\n"))}</pre>`);
      } else {
        html.push(`<pre><code>${escapeHtml(code.join("\n"))}</code></pre>`);
      }
      continue;
    }

    const heading = line.match(/^(#{1,6})\s+(.+)$/);
    if (heading) {
      const level = heading[1].length;
      html.push(`<h${level}>${inlineMarkdown(heading[2])}</h${level}>`);
      i += 1;
      continue;
    }

    if (line.includes("|") && i + 1 < lines.length && /^\s*\|?\s*:?-{3,}:?\s*(\|\s*:?-{3,}:?\s*)+\|?\s*$/.test(lines[i + 1])) {
      const table = [];
      while (i < lines.length && lines[i].includes("|") && lines[i].trim()) {
        table.push(lines[i]);
        i += 1;
      }
      html.push(renderTable(table));
      continue;
    }

    if (/^\s*-\s+/.test(line)) {
      const items = [];
      while (i < lines.length && /^\s*-\s+/.test(lines[i])) {
        items.push(lines[i].replace(/^\s*-\s+/, ""));
        i += 1;
      }
      html.push(`<ul>${items.map((item) => `<li>${inlineMarkdown(item)}</li>`).join("")}</ul>`);
      continue;
    }

    if (/^\s*\d+\.\s+/.test(line)) {
      const items = [];
      while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i])) {
        items.push(lines[i].replace(/^\s*\d+\.\s+/, ""));
        i += 1;
      }
      html.push(`<ol>${items.map((item) => `<li>${inlineMarkdown(item)}</li>`).join("")}</ol>`);
      continue;
    }

    const paragraph = [];
    while (
      i < lines.length &&
      lines[i].trim() &&
      !lines[i].startsWith("#") &&
      !lines[i].startsWith("```") &&
      lines[i].trim() !== '<div class="page-break"></div>' &&
      !/^\s*-\s+/.test(lines[i]) &&
      !/^\s*\d+\.\s+/.test(lines[i]) &&
      !(lines[i].includes("|") && i + 1 < lines.length && /^\s*\|?\s*:?-{3,}:?\s*(\|\s*:?-{3,}:?\s*)+\|?\s*$/.test(lines[i + 1]))
    ) {
      paragraph.push(lines[i].trim());
      i += 1;
    }
    html.push(`<p>${inlineMarkdown(paragraph.join(" "))}</p>`);
  }

  return html.join("\n");
}

function buildHtml(markdown) {
  const body = markdownToHtml(markdown);
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Project Oasis Hardware Design Bible v1.0</title>
<style>
  :root {
    --ink: #111514;
    --muted: #5f6d6a;
    --teal: #09A895;
    --line: #d9e4e2;
    --paper: #ffffff;
    --soft: #f5faf8;
  }
  @page { size: A4; margin: 16mm; }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    color: var(--ink);
    background: #eef3f1;
    font-family: Arial, Helvetica, sans-serif;
    line-height: 1.48;
  }
  .document {
    width: min(1120px, calc(100% - 40px));
    margin: 24px auto;
    padding: 56px;
    background: var(--paper);
    box-shadow: 0 24px 80px rgba(17, 21, 20, 0.12);
  }
  h1, h2, h3, h4 { page-break-after: avoid; line-height: 1.12; }
  h1 { margin: 0 0 18px; font-size: 38px; letter-spacing: -0.02em; }
  h2 { margin: 34px 0 12px; font-size: 25px; border-top: 1px solid var(--line); padding-top: 22px; }
  h3 { margin: 24px 0 8px; font-size: 18px; }
  p { margin: 0 0 12px; }
  a { color: var(--teal); text-decoration: none; }
  ul, ol { padding-left: 22px; }
  li { margin: 4px 0; }
  table {
    width: 100%;
    border-collapse: collapse;
    margin: 14px 0 22px;
    font-size: 13px;
  }
  th, td {
    border: 1px solid var(--line);
    padding: 8px 9px;
    vertical-align: top;
  }
  th { background: var(--soft); text-align: left; }
  code {
    padding: 1px 5px;
    border-radius: 4px;
    background: #eef5f3;
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-size: 0.92em;
  }
  pre {
    overflow: auto;
    white-space: pre-wrap;
    padding: 14px;
    border: 1px solid var(--line);
    border-radius: 8px;
    background: #f7faf9;
    font-size: 12px;
  }
  pre.mermaid {
    background: #fbfdfc;
    text-align: center;
  }
  img {
    display: block;
    max-width: 100%;
    height: auto;
    margin: 16px 0 24px;
    border: 1px solid var(--line);
    border-radius: 8px;
  }
  .page-break {
    break-before: page;
    page-break-before: always;
    height: 1px;
  }
  @media print {
    body { background: #fff; }
    .document { width: auto; margin: 0; padding: 0; box-shadow: none; }
    a { color: inherit; }
  }
</style>
<script type="module">
  import mermaid from "https://cdn.jsdelivr.net/npm/mermaid@10/dist/mermaid.esm.min.mjs";
  mermaid.initialize({ startOnLoad: true, theme: "base", themeVariables: { primaryColor: "#f5faf8", primaryBorderColor: "#09A895", primaryTextColor: "#111514", lineColor: "#09A895" } });
</script>
</head>
<body>
<main class="document">
${body}
</main>
</body>
</html>
`;
}

mkdirSync(exportDir, { recursive: true });
mkdirSync(projectDocumentationExportDir, { recursive: true });
mkdirSync(projectDocumentationSourceDir, { recursive: true });
mkdirSync(projectWebsiteAssetDir, { recursive: true });
mkdirSync(projectDesignRenderDir, { recursive: true });
const markdown = buildMarkdown();
const html = buildHtml(markdown);
writeFileSync(mdOut, markdown, "utf8");
writeFileSync(htmlOut, html, "utf8");
writeFileSync(
  path.join(projectDocumentationExportDir, path.basename(mdOut)),
  markdown.replaceAll("../assets/product_renders/", "../../Design/Renders/"),
  "utf8"
);
writeFileSync(
  path.join(projectDocumentationExportDir, path.basename(htmlOut)),
  html.replaceAll("../assets/product_renders/", "../../Design/Renders/"),
  "utf8"
);
writeFileSync(path.join(projectWebsiteDir, "index.html"), html.replaceAll("../assets/product_renders/", "assets/product_renders/"), "utf8");
for (const source of sources) {
  const projectSource = readFileSync(path.join(rootDir, source.file), "utf8")
    .replaceAll("../../assets/product_renders/", "../../Design/Renders/")
    .replaceAll("../assets/product_renders/", "../../Design/Renders/");
  writeFileSync(path.join(projectDocumentationSourceDir, path.basename(source.file)), projectSource, "utf8");
}
for (const fileName of productRenderFiles) {
  const renderPath = path.join(rootDir, "assets", "product_renders", fileName);
  copyFileSync(renderPath, path.join(projectWebsiteAssetDir, fileName));
  copyFileSync(renderPath, path.join(projectDesignRenderDir, fileName));
}

console.log(`Wrote ${path.relative(rootDir, mdOut)}`);
console.log(`Wrote ${path.relative(rootDir, htmlOut)}`);
console.log(`Wrote ${path.relative(rootDir, path.join(projectDocumentationExportDir, path.basename(mdOut)))}`);
console.log(`Wrote ${path.relative(rootDir, path.join(projectDocumentationExportDir, path.basename(htmlOut)))}`);
console.log(`Wrote ${path.relative(rootDir, path.join(projectWebsiteDir, "index.html"))}`);
