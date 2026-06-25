#!/usr/bin/env node

import { execFileSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join, relative } from "node:path";

function usage() {
  return `Usage: node scripts/release/sync-version.mjs --version <version> [options]

Synchronizes Cargo package versions across RustDB manifests.

Options:
  --version <version>      Version to write, for example 0.2.1 or 0.2.1-beta.1
  --dry-run                Print planned changes without writing files
  --refresh-locks          Run cargo check at the root and rustdb workspace to refresh lockfiles
  --help                   Print this help
`;
}

function parseArgs(argv) {
  const args = { version: null, dryRun: false, refreshLocks: false };
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    switch (arg) {
      case "--version":
        args.version = requireValue(argv, ++index, arg);
        break;
      case "--dry-run":
        args.dryRun = true;
        break;
      case "--refresh-locks":
        args.refreshLocks = true;
        break;
      case "--help":
      case "-h":
        console.log(usage());
        process.exit(0);
        break;
      default:
        if (!arg.startsWith("--") && !args.version) {
          args.version = arg;
          break;
        }
        throw new Error(`Unknown argument: ${arg}\n${usage()}`);
    }
  }
  if (!args.version) {
    throw new Error(`--version is required\n${usage()}`);
  }
  validateVersion(args.version);
  return args;
}

function requireValue(argv, index, arg) {
  const value = argv[index];
  if (!value || value.startsWith("--")) {
    throw new Error(`${arg} requires a value`);
  }
  return value;
}

function validateVersion(version) {
  const semver = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$/;
  if (!semver.test(version)) {
    throw new Error(`Invalid semantic version: ${version}`);
  }
}

function command(name, args, options = {}) {
  const output = execFileSync(name, args, {
    cwd: options.cwd ?? process.cwd(),
    encoding: "utf8",
    stdio: options.stdio ?? ["ignore", "pipe", "pipe"],
  });
  return typeof output === "string" ? output.trim() : "";
}

function repoRoot() {
  return command("git", ["rev-parse", "--show-toplevel"]);
}

function packageFiles(root) {
  const files = [join(root, "Cargo.toml")];
  const crates = join(root, "rustdb", "crates");
  if (existsSync(crates)) {
    for (const name of readdirSync(crates).sort()) {
      const cargoToml = join(crates, name, "Cargo.toml");
      if (existsSync(cargoToml)) {
        files.push(cargoToml);
      }
    }
  }
  return files;
}

function replacePackageVersion(text, version) {
  const packageStart = text.search(/^\[package\]\s*$/m);
  if (packageStart === -1) {
    return { text, changed: false, oldVersion: null };
  }
  const before = text.slice(0, packageStart);
  const rest = text.slice(packageStart);
  const nextSectionOffset = rest.slice(1).search(/^\[/m);
  const packageEnd = nextSectionOffset === -1 ? rest.length : nextSectionOffset + 1;
  const packageText = rest.slice(0, packageEnd);
  const versionMatch = packageText.match(/^version\s*=\s*"([^"]+)"/m);
  if (!versionMatch) {
    return { text, changed: false, oldVersion: null };
  }
  const oldVersion = versionMatch[1];
  const updatedPackageText = packageText.replace(
    /^version\s*=\s*"([^"]+)"/m,
    `version = "${version}"`,
  );
  return {
    text: `${before}${updatedPackageText}${rest.slice(packageEnd)}`,
    changed: oldVersion !== version,
    oldVersion,
  };
}

function main() {
  const args = parseArgs(process.argv.slice(2));
  const root = repoRoot();
  const changes = [];

  for (const file of packageFiles(root)) {
    const original = readFileSync(file, "utf8");
    const result = replacePackageVersion(original, args.version);
    if (result.oldVersion === null) {
      continue;
    }
    changes.push({
      file: relative(root, file),
      oldVersion: result.oldVersion,
      newVersion: args.version,
      changed: result.changed,
    });
    if (result.changed && !args.dryRun) {
      writeFileSync(file, result.text);
    }
  }

  for (const change of changes) {
    const marker = change.changed ? "update" : "keep";
    console.log(`${marker.padEnd(6)} ${change.file}: ${change.oldVersion} -> ${change.newVersion}`);
  }

  if (args.dryRun) {
    console.log("Dry run only; no files written.");
    return;
  }

  if (args.refreshLocks) {
    console.log("Refreshing root Cargo.lock");
    command("cargo", ["check"], { cwd: root, stdio: "inherit" });
    console.log("Refreshing rustdb/Cargo.lock");
    command("cargo", ["check", "--workspace"], { cwd: join(root, "rustdb"), stdio: "inherit" });
  } else {
    console.log("Lockfiles were not refreshed. Run with --refresh-locks or run cargo check manually.");
  }
}

try {
  main();
} catch (error) {
  console.error(error.message);
  process.exit(2);
}
