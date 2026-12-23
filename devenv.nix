{pkgs, ...}: let
  awsRegion = "us-east-1";
in {
  dotenv.enable = true;

  languages = {
    # The one pinned toolchain the laptop, CI and a host's rustup all read.
    rust = {
      enable = true;
      toolchainFile = ./rust-toolchain.toml;
    };
    nix.enable = true;
  };

  # Each hook runs the task CI runs, so a commit and a pull request check the same files the same way.
  git-hooks.hooks = let
    hook = name: check: files: {
      enable = true;
      inherit name files;
      entry = "devenv tasks run checks:${check}";
      pass_filenames = false;
      language = "system";
      fail_fast = true;
    };
  in {
    check-private-files =
      hook "Check no private file is tracked" "private-files" ""
      // {always_run = true;};
    check-timezones =
      hook "Check every derived date has a pinned time zone" "timezones" "(\\.(sql|rs|sh)$|(^|/)[^./]+$)";
    check-metered-reads =
      hook "Check only a study's tape reads the billed ticks" "metered-reads" "(\\.rs|views\\.sql|^checks/metered-reads)$";
    check-rust =
      hook "Check all Rust code" "rust"
      "(\\.rs|Cargo\\.(toml|lock)|(clippy|secretspec|rust-toolchain)\\.toml|views\\.sql|^checks/.+|^host/.+|^tools/.+|devenv\\.(nix|lock|yaml))$";
    check-markdown = hook "Check all Markdown code" "markdown" "\\.md$";
    check-yaml = hook "Check all YAML code" "yaml" "\\.(yaml|yml)$";
    check-toml = hook "Check all TOML code" "toml" "\\.toml$";
    check-nix = hook "Check all Nix code" "nix" "\\.nix$";
  };

  env = {
    # The font snapshot renders with, so a render reads no system font.
    SNAPSHOT_FONTS = "${pkgs.ibm-plex}/share/fonts/truetype";

    AWS_REGION = awsRegion;
    AWS_DEFAULT_REGION = awsRegion;

    # Secretspec CLI configuration
    SECRETSPEC_PROVIDER = "awsps://${awsRegion}?tier=standard";

    # Disable AWS CLI pager so secrets output is not paged
    AWS_PAGER = "";
  };

  packages = with pkgs; [
    alejandra
    awscli2
    cargo-llvm-cov
    cargo-machete
    cargo-mutants
    cargo-nextest # mutate-rust
    charm-freeze # snapshot
    curl
    duckdb # start-duckdb, check-views and check-families
    gh
    git
    jq
    markdownlint-cli
    resvg # snapshot rasterizes freeze's SVG
    secretspec # run-role reads each profile's secrets through it on every host
    ssm-session-manager-plugin # researcher tunnels SSH through SSM
    statix
    taplo
    yamllint
  ];

  # In place reuses the `mutants` profile's build cache, so only a machine's first run builds cold.
  scripts.mutate-rust.exec = ''
    set -euo pipefail
    echo "Running mutation tests on the lines changed in ''${1:?a unified diff file}"
    status=0
    cargo mutants --in-diff "$1" --in-place --output target || status=$?
    leftover=0
    git -C "$DEVENV_ROOT" grep -l "changed by cargo-mutants" -- '*.rs' || leftover=$?
    if [ "$leftover" -eq 0 ]; then
      echo "A mutant is still in the tree; restore the files above before anything else" >&2
      exit 1
    fi
    [ "$leftover" -eq 1 ] || exit "$leftover"
    [ "$status" -eq 0 ] || exit "$status"
    echo "Every mutant in the diff was caught"
  '';

  # Kani is not in nixpkgs: its driver is a cargo install, and its first run fetches a pinned nightly through rustup.
  scripts.prove-rust.exec = ''
    set -euo pipefail
    export PATH="$PATH:${pkgs.rustup}/bin"
    if ! cargo kani --version 2>/dev/null | grep ' 0\.68\.0 ' >/dev/null; then
      cargo install --locked kani-verifier --version 0.68.0
    fi
    cargo kani --lib --output-format terse ''${1:+--harness "$1"}
    echo "Every Kani harness''${1:+ matching $1} is proved"
  '';

  scripts.start-duckdb.exec = ''
    set -euo pipefail
    cd "$DEVENV_ROOT"
    duckdb -init views.sql "$@"
  '';

  scripts.start-inkling.exec = ''
    set -euo pipefail
    cd "$DEVENV_ROOT"
    claude_binary="$(command -v claude || echo "$HOME/.claude/local/claude")"
    [[ -x "$claude_binary" ]] || {
      echo "Error: claude is not on PATH or at ~/.claude/local/claude" >&2
      exit 1
    }
    case "''${INKLING_MODEL:-small}" in
      small) model="thinkingmachines/Inkling-2-Small:peft:262144:serving" ;;
      mini) model="thinkingmachines/Inkling-2-Mini:peft:262144:serving" ;;
      *) model="$INKLING_MODEL" ;;
    esac
    key="$(secretspec get --reason "Starting Claude Code on Inkling" TINKER_API_KEY)"
    # A separate configuration directory keeps memory and transcripts out of Anthropic-served sessions.
    configuration_directory="$HOME/.claude-inkling"
    mkdir -p "$configuration_directory"
    for item in CLAUDE.md RTK.md settings.json keybindings.json skills agents plugins; do
      link="$configuration_directory/$item"
      # -e follows the link, so a dangling one reads as absent and -sfn replaces it; a real file or live link is kept.
      if [[ -e "$HOME/.claude/$item" && ! -e "$link" ]]; then
        ln -sfn "$HOME/.claude/$item" "$link"
      fi
    done
    unset ANTHROPIC_API_KEY
    export CLAUDE_CONFIG_DIR="$configuration_directory" \
      ANTHROPIC_BASE_URL="https://serving.thinkingmachines.dev/prod/anthropic/api" \
      ANTHROPIC_AUTH_TOKEN="$key" \
      ANTHROPIC_MODEL="$model" \
      ANTHROPIC_DEFAULT_OPUS_MODEL="$model" \
      ANTHROPIC_DEFAULT_SONNET_MODEL="$model" \
      ANTHROPIC_DEFAULT_HAIKU_MODEL="$model" \
      CLAUDE_CODE_SUBAGENT_MODEL="$model" \
      ENABLE_TOOL_SEARCH=false \
      DISABLE_PROMPT_CACHING=1 \
      CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1
    exec "$claude_binary" --model "$model" "$@"
  '';

  scripts.check-views.exec = ''
    "$DEVENV_ROOT/checks/views" "$@"
  '';
  scripts.check-families.exec = ''
    "$DEVENV_ROOT/checks/families" "$@"
  '';

  scripts.researcher.exec = ''
    "$DEVENV_ROOT/host/researcher" "$@"
  '';

  scripts.snapshot.exec = ''
    "$DEVENV_ROOT/tools/snapshot" "$@"
  '';

  scripts.update-rust-dependencies.exec = ''
    set -euo pipefail
    cargo update
    echo "Dependencies updated. Review changes: git diff Cargo.lock"
  '';

  # Lints read the files git tracks, so the laptop and CI's clean checkout lint the same set.
  tasks = {
    # --- Rust checks (lint and test run in parallel after format) ---

    "checks:rust:format".exec = ''
      set -euo pipefail
      cargo fmt --all -- --check
    '';

    "checks:rust:lint" = {
      exec = ''
        set -euo pipefail
        cargo clippy --workspace --all-features --all-targets -- -D warnings
      '';
      after = ["checks:rust:format"];
    };
    "checks:rust:test" = {
      exec = ''
        set -euo pipefail
        mkdir -p target/coverage
        cargo llvm-cov --lib --bins --tests --all-features \
          --cobertura \
          --output-path target/coverage/rust.xml

        rate=$(awk 'match($0, /line-rate="([^"]*)"/, a) {print a[1]; exit}' target/coverage/rust.xml)
        rate_pct=$(awk "BEGIN {printf \"%.1f\", ''${rate:-0} * 100}")
        threshold=75
        echo "Rust line coverage: ''${rate_pct}%"
        if awk "BEGIN {exit !(''${rate_pct} + 0 < ''${threshold})}"; then
          echo "Coverage failure: ''${rate_pct}% is below threshold of ''${threshold}%"
          exit 1
        fi
      '';
      after = ["checks:rust:format"];
    };
    "checks:rust:doctest" = {
      exec = ''
        set -euo pipefail
        cargo test --doc --all-features
      '';
      after = ["checks:rust:format"];
    };
    "checks:rust:unused-dependencies" = {
      exec = ''
        set -euo pipefail
        cargo machete
      '';
      after = ["checks:rust:format"];
    };

    # --- Standalone checks ---

    "checks:markdown".exec = ''
      set -euo pipefail
      git ls-files -z '*.md' | xargs -0 -r markdownlint
    '';
    "checks:yaml".exec = ''
      set -euo pipefail
      git ls-files -z '*.yaml' '*.yml' | xargs -0 -r yamllint
    '';
    "checks:toml".exec = ''
      set -euo pipefail
      git ls-files -z '*.toml' | xargs -0 -r taplo fmt --check --no-auto-config
    '';
    "checks:nix".exec = ''
      set -euo pipefail
      git ls-files -z '*.nix' | xargs -0 -r alejandra --check
      git ls-files -z '*.nix' | xargs -0 -r -n 1 statix check -c .statix.toml
    '';
    "checks:private-files".exec = ''
      "$DEVENV_ROOT/checks/private-files"
    '';
    "checks:timezones".exec = ''
      "$DEVENV_ROOT/checks/timezones"
    '';
    "checks:metered-reads".exec = ''
      "$DEVENV_ROOT/checks/metered-reads"
    '';

    "checks:base" = {
      exec = ''
        echo "All base checks passed"
      '';
      after = [
        "checks:nix"
        "checks:markdown"
        "checks:yaml"
        "checks:toml"
      ];
    };

    "checks:all" = {
      exec = ''
        echo "All checks passed"
      '';
      after = [
        "checks:base"
        "checks:private-files"
        "checks:timezones"
        "checks:metered-reads"
        "checks:rust:format"
        "checks:rust:lint"
        "checks:rust:test"
        "checks:rust:doctest"
        "checks:rust:unused-dependencies"
      ];
    };
  };

  # dotenv runs after Nix evaluates this file, so the profile is read at shell start.
  enterShell = ''
    export SECRETSPEC_PROFILE="''${FUND_PROFILE:-development}"
    (
      source "$DEVENV_ROOT/host/versions"
      nix --version | grep -qF "Determinate Nix $NIX_VERSION)" && [[ "$(installed_devenv_version)" == "$DEVENV_VERSION" ]] ||
        echo "Warning: Nix or devenv differs from host/versions (Nix $NIX_VERSION, devenv $DEVENV_VERSION)" >&2
    )
    {
      echo "Fund development environment (secretspec profile: $SECRETSPEC_PROFILE)"
      echo ""
      echo "  Tasks (devenv tasks run <name>):"
      echo "    checks:rust                 All Rust checks (format, lint,"
      echo "                                test with coverage, unused-deps)"
      echo "    checks:base                 Non-language checks (nix, markdown,"
      echo "                                yaml, toml)"
      echo "    checks:private-files        Fail on any tracked private file"
      echo "    checks:timezones            Fail on a date derived in the machine's"
      echo "                                time zone"
      echo "    checks:metered-reads        Fail on a read of the billed ticks"
      echo "                                outside a study's tape"
      echo "    checks:all                  All checks combined"
      echo ""
      echo "  Scripts:"
      echo "    update-rust-dependencies    Update the Cargo lockfile"
      echo "    start-duckdb                DuckDB with the archive views"
      echo "    start-inkling [claude args] Claude Code on Inkling (INKLING_MODEL"
      echo "                                picks mini or small)"
      echo "    check-views                 Fail on any archive view that is empty"
      echo "    check-families              Fail on a declared question read more"
      echo "                                times than its smallest family"
      echo "    mutate-rust <diff>          Mutation-test the lines a diff changes"
      echo "    prove-rust [harness]        Run the Kani proofs in src/common, or"
      echo "                                those whose name contains harness"
      echo "    researcher <command>        Hold, push to and run studies on the"
      echo "                                FUND_PROFILE researcher (--help)"
      echo "    snapshot <mode> <target>    Render public code, a fixture or a"
      echo "                                commit as a branded PNG"
    } >&2
  '';
}
