#!/usr/bin/env node

import { execFileSync } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

function usage() {
  return `Usage: node scripts/release/release-plan.mjs [options]

Builds a release plan for merging branches, syncing versions, building binaries,
and staging future npm artifacts. It does not merge, build, tag, or publish.

Options:
  --version <version>      Base release version; defaults to root Cargo.toml version
  --channel <name>         Pre-release channel appended to version, for example beta.1
  --base <branch>          Base branch for the release, default main
  --branch <branch>        Branch to merge into the release; can be repeated
  --branches <a,b>         Comma-separated branch list
  --write                  Write target/release/release-plan-<version>.json
  --prepare-dirs           Create target/release, target/npm-stage, and target/npm-dist dirs
  --json                   Print JSON instead of Markdown
  --help                   Print this help
`;
}

function parseArgs(argv) {
  const args = {
    version: null,
    channel: null,
    base: "main",
    branches: [],
    write: false,
    prepareDirs: false,
    json: false,
  };
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    switch (arg) {
      case "--version":
        args.version = requireValue(argv, ++index, arg);
        break;
      case "--channel":
        args.channel = requireValue(argv, ++index, arg);
        break;
      case "--base":
        args.base = requireValue(argv, ++index, arg);
        break;
      case "--branch":
        args.branches.push(requireValue(argv, ++index, arg));
        break;
      case "--branches":
        args.branches.push(...splitList(requireValue(argv, ++index, arg)));
        break;
      case "--write":
        args.write = true;
        break;
      case "--prepare-dirs":
        args.prepareDirs = true;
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

function rootVersion(root) {
  const text = readFileSync(join(root, "Cargo.toml"), "utf8");
  const match = text.match(/^\[package\][\s\S]*?^version\s*=\s*"([^"]+)"/m);
  if (!match) {
    throw new Error("Could not read version from root Cargo.toml");
  }
  return match[1];
}

function releaseVersion(baseVersion, channel) {
  if (!channel) {
    return baseVersion;
  }
  if (baseVersion.includes("-")) {
    return baseVersion;
  }
  return `${baseVersion}-${channel}`;
}

function branchHead(root, branch) {
  return optionalCommand("git", ["rev-parse", "--short=12", branch], { cwd: root });
}

function main() {
  const args = parseArgs(process.argv.slice(2));
  const root = repoRoot();
  const baseVersion = args.version ?? rootVersion(root);
  const version = releaseVersion(baseVersion, args.channel);
  const tag = `v${version}`;
  const dirty = command("git", ["status", "--porcelain"], { cwd: root })
    .split("\n")
    .filter(Boolean);
  const currentBranch = optionalCommand("git", ["branch", "--show-current"], { cwd: root });
  const head = command("git", ["rev-parse", "--short=12", "HEAD"], { cwd: root });
  const paths = releasePaths(version);
  const plan = {
    generatedAt: new Date().toISOString(),
    root,
    currentBranch,
    head,
    dirty,
    base: {
      name: args.base,
      head: branchHead(root, args.base),
    },
    branches: args.branches.map((name) => ({
      name,
      head: branchHead(root, name),
    })),
    version,
    tag,
    paths,
    steps: releaseSteps(args.base, args.branches, version, tag),
    notes: [
      "Generated target/ outputs are intentionally ignored and should not be committed.",
      "This script plans the release; it does not merge branches, build binaries, create tags, or publish packages.",
      "Use release branches or pull requests for reviewed merge work before tagging.",
    ],
  };

  if (args.prepareDirs || args.write) {
    prepareDirs(root, paths);
  }
  if (args.write) {
    const output = join(root, "target", "release", `release-plan-${version}.json`);
    writeFileSync(output, `${JSON.stringify(plan, null, 2)}\n`);
    plan.writtenPlan = output;
  }

  if (args.json) {
    console.log(JSON.stringify(plan, null, 2));
  } else {
    printMarkdown(plan);
  }
}

function releasePaths(version) {
  return {
    binaryDir: "target/release",
    serverBinary: "target/release/rustdb-server",
    ctlBinary: "target/release/rustdbctl",
    npmStageDir: "target/npm-stage",
    npmPackagesDir: "target/npm-stage/packages",
    npmRustdbPackage: "target/npm-stage/packages/rustdb",
    npmPlatformPackage: "target/npm-stage/packages/rustdb-darwin-arm64",
    npmDistDir: "target/npm-dist",
    npmRustdbTarball: `target/npm-dist/ryzhov-rustdb-${version}.tgz`,
    npmPlatformTarball: `target/npm-dist/ryzhov-rustdb-darwin-arm64-${version}.tgz`,
    sha256Sums: "target/npm-dist/SHA256SUMS",
    manifest: "target/npm-dist/manifest.json",
  };
}

function releaseSteps(base, branches, version, tag) {
  const mergeSteps = branches.map((branch) => `git merge --no-ff ${branch}`);
  return [
    "git status --short",
    "git fetch origin --tags",
    `git checkout ${base}`,
    "git pull --ff-only",
    ...mergeSteps,
    `node scripts/release/sync-version.mjs --version ${version} --refresh-locks`,
    "cargo fmt --check",
    "cargo test --workspace --manifest-path rustdb/Cargo.toml",
    "cargo build --release -p rustdb-server --manifest-path rustdb/Cargo.toml",
    "if the cli feature exists: cargo build --release --features cli --bin rustdbctl",
    "stage npm package metadata and binaries under target/npm-stage",
    "create tarballs under target/npm-dist",
    "write target/npm-dist/SHA256SUMS and target/npm-dist/manifest.json",
    `node scripts/release/create-tag.mjs --version ${version} --tag ${tag}`,
    `git push origin ${base}`,
    `git push origin ${tag}`,
  ];
}

function prepareDirs(root, paths) {
  const dirs = [
    paths.binaryDir,
    paths.npmStageDir,
    paths.npmPackagesDir,
    paths.npmRustdbPackage,
    paths.npmPlatformPackage,
    paths.npmDistDir,
  ];
  for (const dir of dirs) {
    mkdirSync(join(root, dir), { recursive: true });
  }
}

function printMarkdown(plan) {
  console.log(`# RustDB release plan ${plan.version}`);
  console.log("");
  console.log(`Generated: ${plan.generatedAt}`);
  console.log(`Current branch: ${plan.currentBranch || "(detached)"} @ ${plan.head}`);
  console.log(`Base: ${plan.base.name}${plan.base.head ? ` @ ${plan.base.head}` : " (missing)"}`);
  console.log(`Tag: ${plan.tag}`);
  if (plan.dirty.length > 0) {
    console.log("");
    console.log("Working tree is dirty:");
    for (const line of plan.dirty) {
      console.log(`- ${line}`);
    }
  }
  console.log("");
  console.log("Branches to merge:");
  if (plan.branches.length === 0) {
    console.log("- none");
  } else {
    for (const branch of plan.branches) {
      console.log(`- ${branch.name}${branch.head ? ` @ ${branch.head}` : " (missing)"}`);
    }
  }
  console.log("");
  console.log("Generated paths:");
  for (const [name, value] of Object.entries(plan.paths)) {
    console.log(`- ${name}: \`${value}\``);
  }
  console.log("");
  console.log("Steps:");
  plan.steps.forEach((step, index) => {
    console.log(`${index + 1}. \`${step}\``);
  });
  if (plan.writtenPlan) {
    console.log("");
    console.log(`Wrote: ${plan.writtenPlan}`);
  }
}

try {
  main();
} catch (error) {
  console.error(error.message);
  process.exit(2);
}
