#!/usr/bin/env node

import { execFileSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";

function usage() {
  return `Usage: node scripts/release/check-release-state.mjs [options]

Checks whether the checkout is in a reasonable state for planning a release.

Options:
  --base <branch>          Base branch for merge planning, default main
  --branch <branch>        Branch expected to be merged; can be repeated
  --branches <a,b>         Comma-separated branch list
  --version <version>      Expected package version
  --allow-dirty            Report dirty state but do not fail on it
  --json                   Print machine-readable JSON
  --help                   Print this help
`;
}

function parseArgs(argv) {
  const args = {
    base: "main",
    branches: [],
    expectedVersion: null,
    allowDirty: false,
    json: false,
  };

  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    switch (arg) {
      case "--base":
        args.base = requireValue(argv, ++index, arg);
        break;
      case "--branch":
        args.branches.push(requireValue(argv, ++index, arg));
        break;
      case "--branches":
        args.branches.push(...splitList(requireValue(argv, ++index, arg)));
        break;
      case "--version":
        args.expectedVersion = requireValue(argv, ++index, arg);
        break;
      case "--allow-dirty":
        args.allowDirty = true;
        break;
      case "--json":
        args.json = true;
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

  args.branches = [...new Set(args.branches.filter(Boolean))];
  return args;
}

function requireValue(argv, index, arg) {
  const value = argv[index];
  if (!value || value.startsWith("--")) {
    throw new Error(`${arg} requires a value`);
  }
  return value;
}

function splitList(value) {
  return value
    .split(",")
    .map((entry) => entry.trim())
    .filter(Boolean);
}

function command(name, args, options = {}) {
  return execFileSync(name, args, {
    cwd: options.cwd ?? process.cwd(),
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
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

function readPackageVersion(file) {
  const text = readFileSync(file, "utf8");
  const packageStart = text.search(/^\[package\]\s*$/m);
  if (packageStart === -1) {
    return null;
  }
  const rest = text.slice(packageStart);
  const nextSection = rest.slice(1).search(/^\[/m);
  const packageText = nextSection === -1 ? rest : rest.slice(0, nextSection + 1);
  const match = packageText.match(/^version\s*=\s*"([^"]+)"/m);
  return match?.[1] ?? null;
}

function branchInfo(root, name, base) {
  const exists = optionalCommand("git", ["rev-parse", "--verify", "--quiet", `${name}^{commit}`], {
    cwd: root,
  });
  if (!exists) {
    return { name, exists: false, baseIsAncestor: false, head: null };
  }

  const head = command("git", ["rev-parse", "--short=12", name], { cwd: root });
  const baseIsAncestor =
    optionalCommand("git", ["merge-base", "--is-ancestor", base, name], { cwd: root }) !== null;
  return { name, exists: true, baseIsAncestor, head };
}

function main() {
  const args = parseArgs(process.argv.slice(2));
  const root = repoRoot();
  const versions = packageFiles(root)
    .map((file) => ({
      file: relative(root, file),
      version: readPackageVersion(file),
    }))
    .filter((entry) => entry.version);
  const uniqueVersions = [...new Set(versions.map((entry) => entry.version))];
  const version = args.expectedVersion ?? uniqueVersions[0] ?? null;
  const versionMatches = version
    ? versions.filter((entry) => entry.version !== version)
    : versions;
  const statusLines = optionalCommand("git", ["status", "--porcelain"], { cwd: root })
    ?.split("\n")
    .filter(Boolean) ?? [];
  const branch = optionalCommand("git", ["branch", "--show-current"], { cwd: root });
  const head = command("git", ["rev-parse", "--short=12", "HEAD"], { cwd: root });
  const upstream = optionalCommand("git", ["rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"], {
    cwd: root,
  });
  const tag = version ? `v${version}` : null;
  const tagExists = tag
    ? optionalCommand("git", ["rev-parse", "--verify", "--quiet", `refs/tags/${tag}`], {
        cwd: root,
      }) !== null
    : false;
  const branches = [args.base, ...args.branches].map((name) => branchInfo(root, name, args.base));

  const failures = [];
  if (!args.allowDirty && statusLines.length > 0) {
    failures.push("working tree is not clean");
  }
  if (versionMatches.length > 0) {
    failures.push("package versions are not synchronized");
  }
  for (const info of branches) {
    if (!info.exists) {
      failures.push(`branch does not exist: ${info.name}`);
    }
  }
  if (tagExists) {
    failures.push(`tag already exists: ${tag}`);
  }

  const report = {
    ok: failures.length === 0,
    root,
    branch,
    upstream,
    head,
    expectedVersion: version,
    versions,
    dirty: statusLines,
    branches,
    tag,
    tagExists,
    failures,
  };

  if (args.json) {
    console.log(JSON.stringify(report, null, 2));
  } else {
    printHumanReport(report, args.allowDirty);
  }

  if (!report.ok) {
    process.exit(1);
  }
}

function printHumanReport(report, allowDirty) {
  console.log("RustDB release state");
  console.log(`Root:     ${report.root}`);
  console.log(`Branch:   ${report.branch || "(detached)"}`);
  console.log(`Upstream: ${report.upstream || "(none)"}`);
  console.log(`HEAD:     ${report.head}`);
  console.log(`Version:  ${report.expectedVersion || "(not found)"}`);
  console.log(`Tag:      ${report.tag || "(not planned)"}${report.tagExists ? " (exists)" : ""}`);
  console.log("");
  console.log("Package versions:");
  for (const entry of report.versions) {
    console.log(`  ${entry.version.padEnd(16)} ${entry.file}`);
  }
  console.log("");
  console.log(`Working tree: ${report.dirty.length === 0 ? "clean" : "dirty"}`);
  if (report.dirty.length > 0) {
    for (const line of report.dirty) {
      console.log(`  ${line}`);
    }
    if (allowDirty) {
      console.log("  dirty state allowed by --allow-dirty");
    }
  }
  console.log("");
  console.log("Branches:");
  for (const info of report.branches) {
    const state = info.exists ? info.head : "missing";
    const ancestry = info.name === report.branches[0].name
      ? "base"
      : info.baseIsAncestor
        ? "base ancestor"
        : "base not ancestor";
    console.log(`  ${info.name.padEnd(28)} ${state} ${ancestry}`);
  }
  if (report.failures.length > 0) {
    console.log("");
    console.log("Failures:");
    for (const failure of report.failures) {
      console.log(`  - ${failure}`);
    }
  }
}

try {
  main();
} catch (error) {
  console.error(error.message);
  process.exit(2);
}
