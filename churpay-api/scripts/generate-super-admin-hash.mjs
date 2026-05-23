#!/usr/bin/env node
/**
 * Generate bcrypt hash for super admin password
 * Usage: node scripts/generate-super-admin-hash.mjs <password>
 */

import bcrypt from "bcryptjs";

const password = process.argv[2];

if (!password) {
  console.error("Usage: node scripts/generate-super-admin-hash.mjs <password>");
  console.error("Example: node scripts/generate-super-admin-hash.mjs 'my-secure-password'");
  process.exit(1);
}

const hash = bcrypt.hashSync(password, 10);

console.log("\n=== Super Admin Password Hash ===");
console.log("Add this to your .env file:");
console.log(`SUPER_ADMIN_PASSWORD_HASH=${hash}`);
console.log("\nYou can now remove SUPER_ADMIN_PASSWORD from your .env file.\n");
