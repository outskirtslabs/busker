{
  description = "Busker development environment and package";

  inputs = {
    nixpkgs.url = "github:ramblurr/nixpkgs/channel/personal-unstable";
    devshell.url = "github:numtide/devshell";
    devshell.inputs.nixpkgs.follows = "nixpkgs";
    devenv.url = "github:ramblurr/nix-devenv";
    devenv.inputs.nixpkgs.follows = "nixpkgs";
    clj-helpers.url = "github:outskirtslabs/clojure-nix-locker-helpers";
    clj-helpers.inputs.nixpkgs.follows = "nixpkgs";
    zig2nix.url = "github:Cloudef/zig2nix";
    zig2nix.inputs.nixpkgs.follows = "nixpkgs";
    h2o-zig.url = "github:outskirtslabs/h2o-zig";
    h2o-zig.inputs.nixpkgs.follows = "nixpkgs";
    h2o-zig.inputs.zig2nix.follows = "zig2nix";
  };

  outputs =
    inputs@{
      self,
      devenv,
      devshell,
      clj-helpers,
      h2o-zig,
      zig2nix,
      ...
    }:
    devenv.lib.mkFlake ./. {
      inherit inputs;
      systems = [
        "x86_64-linux"
        #"aarch64-linux"
        #"x86_64-darwin"
        #"aarch64-darwin"
      ];
      nixpkgs.config.allowUnsupportedSystem = true;
      withOverlays = [
        devshell.overlays.default
        devenv.overlays.default
      ];

      packages =
        let
          clojureLib = clj-helpers.lib;
          gitRev =
            if self ? rev then
              self.rev
            else if self ? dirtyRev then
              self.dirtyRev
            else
              "dirty";
        in
        rec {
          apple-sdk = pkgs: pkgs.callPackage ./nix/pkgs/apple-sdk.nix { };
          locker = pkgs: (busker pkgs).locker;
          shim =
            pkgs:
            pkgs.callPackage ./nix/pkgs/shim.nix {
              inherit clojureLib gitRev zig2nix;
              apple-sdk = self.packages.${pkgs.system}.apple-sdk;
            };
          busker =
            pkgs:
            pkgs.callPackage ./nix/pkgs/busker.nix {
              inherit clojureLib gitRev;
              shim = self.packages.${pkgs.system}.shim;
            };
          default = busker;
        };

      devShell =
        pkgs:
        let
          zig = zig2nix.packages.${pkgs.system}.zig-0_17_1;
          zig2nixEnv = zig2nix.outputs.zig-env.${pkgs.system} { inherit zig; };
          apple-sdk = self.packages.${pkgs.system}.apple-sdk;
          javaVersion = "25";
        in
        pkgs.devshell.mkShell {
          imports = [
            devenv.capsules.base
            devenv.capsules.clojure
          ];
          commands = [
            {
              package = self.packages.${pkgs.system}.locker;
            }
          ];
          packages = [
            pkgs.pebble
            pkgs.cfssl
            (pkgs.curlFull.overrideAttrs (prev: {
              pname = prev.pname + "-ssls";
              configureFlags = prev.configureFlags or [ ] ++ [
                "--enable-ssls-export"
              ];
            }))
            pkgs.hcloud
            pkgs.cmake
            pkgs.ninja
            pkgs.mermaid-cli
            pkgs.pkg-config
            pkgs.makeWrapper
            pkgs.brotli
            pkgs.openssl
            pkgs.libcap
            pkgs.libuv
            pkgs.perl
            pkgs.zlib
            pkgs.zstd
            pkgs.wslay
            pkgs.bison
            pkgs.ruby
            pkgs.liburing
            zig
            # zon2lock expects `zig fetch --save` to unpack into the zig-pkg
            # directory of its temporary directory (zig2nix
            # src/zig2nix/src/zon2lock.zig), so it must not see ZIG_LOCAL_PKG_DIR.
            (pkgs.writeShellScriptBin "zig2nix" ''
              unset ZIG_LOCAL_PKG_DIR
              exec ${zig2nixEnv.zig2nix}/bin/zig2nix "$@"
            '')
            pkgs.gdb
            pkgs.clojure-lsp
            pkgs.jdt-language-server
            pkgs.clang-tools
            pkgs.clj-kondo
            pkgs.cljfmt
            pkgs.bbin
            pkgs.git
            apple-sdk
            pkgs.wrk
            pkgs.nghttp2
          ];
          env = [
            {
              name = "APPLE_SDK_PATH";
              value = "${apple-sdk}";
            }
            # Zig keeps its build cache and unpacked dependencies in the project
            # by default, so every checkout would compile H2O and BoringSSL again.
            {
              name = "ZIG_LOCAL_CACHE_DIR";
              eval = "\${ZIG_LOCAL_CACHE_DIR:-\${XDG_CACHE_HOME:-$HOME/.cache}/zig}";
            }
            {
              name = "ZIG_LOCAL_PKG_DIR";
              eval = "\${ZIG_LOCAL_PKG_DIR:-\${XDG_CACHE_HOME:-$HOME/.cache}/zig/pkg}";
            }
          ];
        };
    };
}
