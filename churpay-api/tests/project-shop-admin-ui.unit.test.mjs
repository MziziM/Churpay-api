import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const adminHtml = await readFile(new URL("../public/admin/index.html", import.meta.url), "utf8");
const adminApp = await readFile(new URL("../public/admin/app.js", import.meta.url), "utf8");
const givingPage = await readFile(new URL("../public/give.html", import.meta.url), "utf8");
const projectsPage = await readFile(new URL("../../churpay-web/src/App.jsx", import.meta.url), "utf8");
const paymentRoutes = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const publicRoutes = await readFile(new URL("../src/routes.public.js", import.meta.url), "utf8");
const shopGalleryMigration = await readFile(new URL("../migrations/20260716_1000__project_shop_photo_gallery.sql", import.meta.url), "utf8");
const standaloneShopMigration = await readFile(new URL("../migrations/20260717_0900__standalone_fundraising_shop.sql", import.meta.url), "utf8");

test("project shop uses the in-app confirmation dialog", () => {
  assert.match(adminHtml, /id="confirmDialog" class="confirm-dialog admin-confirm-dialog"/);
  assert.doesNotMatch(adminApp, /window\.confirm\("Archive this item/);
  assert.match(adminApp, /title: "Archive shop item\?"/);
});

test("project shop items can be edited through the existing update route", () => {
  assert.match(adminHtml, /id="shopItemId" type="hidden"/);
  assert.match(adminHtml, /id="shopItemCancelEditBtn"/);
  assert.match(adminApp, /function openShopItemForEdit\(item\)/);
  assert.match(adminApp, /apiRequest\(`\/api\/admin\/project-items\/\$\{encodeURIComponent\(editingItemId\)\}`/);
  assert.match(adminApp, /method: "PATCH"/);
});

test("preview opens the exact item in direct shop mode", () => {
  assert.match(adminApp, /function buildShopItemPreviewUrl\(item\)/);
  assert.match(adminApp, /url\.searchParams\.set\("shop", "1"\)/);
  assert.match(adminApp, /url\.searchParams\.set\("item", String\(item\.id\)\)/);
  assert.match(adminApp, /previewLink\.href = previewUrl \|\| "#"/);
  assert.match(adminApp, /previewLink\.target = "_blank"/);
  assert.match(givingPage, /var requestedItem = new URLSearchParams\(window\.location\.search\)\.get\("item"\)/);
  assert.match(givingPage, /openShopSheet\(previewItem\)/);
});

test("approved projects can be previewed and edited in place", () => {
  assert.match(adminApp, /const editableStatuses = \["pending", "rejected", "draft", "approved"\]/);
  assert.match(adminApp, /previewLink\.href = previewUrl/);
  assert.doesNotMatch(adminApp, /Approved projects are locked\. Submit a new project/);
  assert.match(paymentRoutes, /const nextStatus = currentStatus === "APPROVED" \? "APPROVED" : "PENDING"/);
  assert.match(paymentRoutes, /status = \$12/);
  assert.match(paymentRoutes, /approved_at = case when \$12 = 'APPROVED' then approved_at else null end/);
});

test("shop products are separated from project pages", () => {
  assert.doesNotMatch(givingPage, /projectStoryIntro\.insertAdjacentElement\("afterend", shopSection\)/);
  assert.doesNotMatch(projectsPage, /className="pjm-shop-item"/);
  assert.doesNotMatch(projectsPage, /Every purchase supports this project/);
  assert.match(projectsPage, /\/g\/\$\{joinCode\}\?shop=1&item=\$\{itemId\}&v=20260717shop4/);
});

test("project shop requires one photo and supports up to three", () => {
  assert.match(adminHtml, /id="shopItemPhoto" type="file" accept="image\/\*" multiple/);
  assert.match(adminHtml, /Product photos \(1–3\)/);
  assert.match(adminApp, /const availableSlots = Math\.max\(0, 3 - existingUrls\.length\)/);
  assert.match(adminApp, /new Set\(\[\.\.\.existingUrls, \.\.\.urls\.filter\(Boolean\)\]\)/);
  assert.match(adminApp, /This item already has 3 product photos/);
  assert.match(adminApp, /async function compressShopItemPhoto\(source\)/);
  assert.match(adminApp, /SHOP_ITEM_PHOTO_DATA_URL_MAX_LENGTH = 180000/);
  assert.match(adminApp, /timeoutMs: SHOP_ITEM_SAVE_TIMEOUT_MS/);
  assert.match(adminApp, /Add at least one product photo/);
  assert.match(paymentRoutes, /function normalizeShopPhotoUrls\(input, fallback = ""\)/);
  assert.match(paymentRoutes, /i\.photo_urls as "photoUrls"/);
  assert.match(paymentRoutes, /if \(!photoUrls\.length\) return res\.status\(400\)/);
  assert.match(publicRoutes, /i\.photo_urls as "photoUrls"/);
  assert.match(shopGalleryMigration, /add column if not exists photo_urls jsonb/);
  assert.match(shopGalleryMigration, /jsonb_array_length\(photo_urls\) <= 3/);
});

test("public shop preview includes a product photo gallery", () => {
  assert.match(givingPage, /id="shopSheetGallery"/);
  assert.match(givingPage, /function shopItemPhotos\(item\)/);
  assert.match(givingPage, /function renderShopSheetGallery\(item\)/);
  assert.match(givingPage, /Show product photo/);
  assert.match(projectsPage, /function getShopItemPhotos\(item\)/);
});

test("shop checkout uses a wide two-column desktop layout and a compact mobile sheet", () => {
  assert.match(givingPage, /class="shop-sheet-layout"/);
  assert.match(givingPage, /class="shop-sheet-media"/);
  assert.match(givingPage, /class="shop-sheet-purchase"/);
  assert.match(givingPage, /@media \(min-width: 800px\)[\s\S]*?\.shop-sheet \{[\s\S]*?max-width: 1000px/);
  assert.match(givingPage, /grid-template-columns: minmax\(0, 1\.15fr\) minmax\(360px, \.85fr\)/);
  assert.match(givingPage, /\.shop-sheet \{[\s\S]*?max-width: 480px/);
});

test("public shop displays every size with its remaining stock", () => {
  assert.match(givingPage, /function shopVariantStockLabel\(variant\)/);
  assert.match(givingPage, /variants\.map\(shopVariantStockLabel\)\.join\(" · "\)/);
  assert.match(givingPage, /chip\.textContent = shopVariantStockLabel\(variant\)/);
  assert.match(givingPage, /label \+ " \(" \+ stock \+ " left\)"/);
  assert.match(projectsPage, /function getShopItemStockSummary\(item\)/);
  assert.match(projectsPage, /className="fs-product-stock"/);
});

test("shop stock parser preserves XL and XXL size labels", () => {
  const sourceMatch = adminApp.match(/  function parseShopVariantsText\(text\) \{[\s\S]*?\n  \}\n\n  function shopVariantsLabel/);
  assert.ok(sourceMatch, "parseShopVariantsText source should be present");
  const parserSource = sourceMatch[0].replace(/\n\n  function shopVariantsLabel[\s\S]*$/, "").replace(/^  /gm, "");
  const parseShopVariantsText = Function(`${parserSource}; return parseShopVariantsText;`)();
  assert.deepEqual(parseShopVariantsText("S x10, XL x8, XXL x4"), [
    { key: "S", label: "S", stock: 10 },
    { key: "XL", label: "XL", stock: 8 },
    { key: "XXL", label: "XXL", stock: 4 },
  ]);
});

test("fundraising shop has a standalone workspace under Projects", () => {
  assert.match(adminHtml, /data-projects-view="projects"[^>]*>Projects<\/button>/);
  assert.match(adminHtml, /data-projects-view="shop"[^>]*>Fundraising shop<\/button>/);
  assert.match(adminHtml, /id="projectsManagementView"/);
  assert.match(adminHtml, /id="projectsShopView" class="admin-projects-view hidden"/);
  assert.match(adminApp, /path === "\/admin\/projects\/shop"/);
  assert.match(adminApp, /function setProjectsView\(view, \{ pushHistory = false \} = \{\}\)/);
  assert.match(adminApp, /nextView === "shop" \? "\/admin\/projects\/shop" : "\/admin\/projects"/);
  assert.match(adminApp, /Manage products, stock, fulfilment, and orders in your church fundraising shop/);
});

test("fundraising shop is also a standalone public website destination", () => {
  assert.match(publicRoutes, /router\.get\(\["\/fundraising-shop\/items", "\/project-shop\/items"\]/);
  assert.match(publicRoutes, /i\.fund_id as "fundId"/);
  assert.match(publicRoutes, /c\.join_code as "joinCode"/);
  assert.match(publicRoutes, /f\.code as "fundCode"/);
  assert.match(projectsPage, /function FundraisingShopPage\(\)/);
  assert.match(projectsPage, /api\/public\/fundraising-shop\/items\?limit=60/);
  assert.match(projectsPage, /<Route path="\/shop" element=\{<FundraisingShopPage \/>\} \/>/);
  assert.match(projectsPage, /to: "\/shop", page: "shop", label: "Fundraising shop"/);
  assert.match(projectsPage, /className="fs-product-stock"/);
  assert.match(projectsPage, /\?shop=1&item=/);
});

test("standalone shop stores products and orders against funds, not projects", () => {
  assert.match(standaloneShopMigration, /project_items[\s\S]*add column if not exists fund_id/);
  assert.match(standaloneShopMigration, /alter column project_id drop not null/);
  assert.match(standaloneShopMigration, /set project_id = null,[\s\S]*fee_bearer = 'BAKED'/);
  assert.match(standaloneShopMigration, /project_orders[\s\S]*add column if not exists fund_id/);
  assert.match(paymentRoutes, /router\.post\("\/admin\/shop\/items"/);
  assert.match(paymentRoutes, /insert into project_items \([\s\S]*church_id, project_id, fund_id/);
  assert.match(paymentRoutes, /values \(\$1,null,\$2/);
  assert.match(publicRoutes, /delivery_destination, total_due, fund_id, status/);
});

test("shop calculates the final customer price from the church-entered price", () => {
  assert.match(adminHtml, /Church selling price \(before Churpay fee\)/);
  assert.match(adminHtml, /final customer price automatically/);
  assert.doesNotMatch(adminHtml, /Who carries the fees\?/i);
  assert.match(paymentRoutes, /fee_bearer = 'BAKED'/);
  assert.match(publicRoutes, /const pricing = await buildFeeBreakdown\(totalDue, church\.id\)/);
  assert.match(publicRoutes, /customerPrice/);
  assert.match(givingPage, /shopCustomerPricing\(item\.price\)\.total/);
  assert.match(givingPage, /Final price\. Churpay fees are included/);
  assert.doesNotMatch(givingPage, /A small processing fee is added at secure checkout/);
});
