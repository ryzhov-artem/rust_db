#!/usr/bin/env node

import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { join } from "node:path";

function usage() {
  return `Usage: node scripts/release/create-tag.mjs [options]

Creates an annotated release tag for the current commit. The script never pushes.

Options:
  --version <version>      Release version; defaults to root Cargo.toml version
  --tag <tag>              Tag name; defaults to v<version>
  --message <message>      Tag message; defaults to "Release <tag>"
  --allow-dirty            Allow tagging with a dirty working tree
  --dry-run                Print the tag command without creating a tag
  --help                   Print this help
`;
}

function parseArgs(argv) {
  const args = {
    version: null,
    tag: null,
    message: null,
    allowDirty: false,
    dryRun: false,
  };
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    switch (arg) {
      case "--version":
        args.version = requireValue(argv, ++index, arg);
        break;
      case "--tag":
        args.tag = requireValue(argv, ++index, arg);
        break;
      case "--message":
        args.message = requireValue(argv, ++index, arg);
        break;
      case "--allow-dirty":
        args.allowDirty = true;
        break;
      case "--dry-run":
        args.dryRun = true;
        break;
      case "--help":
      case "-h":
        console.log(usage());
        process.exit(0);
        break;
      default:
        throw new Error(`Unknown argument: ${arg}\n${usage()}`);
    }
  }
  return args;
}

function requireValue(argv, index, arg) {
  const value = argv[index];
  if (!value || value.startsWith("--")) {
    throw new Error(`${arg} requires a value`);
  }
  return value;
}

function command(name, args, options = {}) {
  return execFileSync(name, args, {
    cwd: options.cwd ?? process.cwd(),
    encoding: "utf8",
    stdio: options.stdio ?? ["ignore", "pipe", "pipe"],
  }).trim();
}

function optionalCommand(name, args, options = {}) {
  try {
    return command(name, args, options);
  } catch {
    return null;
  }
}

function repoRoot() {
  return command("git", ["rev-parse", "--show-toplevel"]);
}

function rootVersion(root) {
  const text = readFileSync(join(root, "Cargo.toml"), "utf8");
  const match = text.match(/^\[package\][\s\S]*?^version\s*=\s*"([^"]+)"/m);
  if (!match) {
    throw new Error("Could not read version from root Cargo.toml");
  }
  return match[1];
}

function main() {
  const args = parseArgs(process.argv.slice(2));
  const root = repoRoot();
  const version = args.version ?? rootVersion(root);
  const tag = args.tag ?? `v${version}`;
  const message = args.message ?? `Release ${tag}`;
  const dirty = command("git", ["status", "--porcelain"], { cwd: root });

  if (dirty && !args.allowDirty) {
    throw new Error("Working tree is not clean. Commit or stash changes before tagging.");
  }

  const existing = optionalCommand("git", ["rev-parse", "--verify", "--quiet", `refs/tags/${tag}`], {
    cwd: root,
  });
  if (existing) {
    throw new Error(`Tag already exists: ${tag}`);
  }

  const commandLine = ["git", "tag", "-a", tag, "-m", message];
  console.log(commandLine.map(shellQuote).join(" "));
  if (!args.dryRun) {
    command("git", ["tag", "-a", tag, "-m", message], { cwd: root });
    console.log(`Created tag: ${tag}`);
    console.log(`Push with: git push origin ${tag}`);
  } else {
    console.log("Dry run only; no tag created.");
  }
}

function shellQuote(value) {
  if (/^[A-Za-z0-9_./:=@+-]+$/.test(value)) {
    return value;
  }
  return `'${value.replaceAll("'", "'\\''")}'`;
}

try {
  main();
} catch (error) {
  console.error(error.message);
  process.exit(2);
}
