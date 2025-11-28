{
  description = "A Google Scholar batch scraper packaged with Nix.";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = import nixpkgs { inherit system; };
        # Explicitly lock Python to version 3.12
        python = pkgs.python312;
        pythonPackages = pkgs.python312Packages;
      in
      {
        # 1. Define the paperbot package using buildPythonApplication
        packages.paperbot = pythonPackages.buildPythonApplication {
          pname = "paperbot";
          version = "0.1.0";
          
          src = ./.;

          format = "other";

          propagatedBuildInputs = with pythonPackages; [
            pandas
            scholarly
            toml
            tqdm
            colorama
            httpx
          ];

          installPhase = ''
            runHook preInstall
            install -D -m 755 paperbot.py $out/bin/paperbot
            runHook postInstall
          '';
        };

        packages.default = self.packages.${system}.paperbot;

        # 2. Define the default runnable app
        apps.default = {
          type = "app";
          program = "${self.packages.${system}.paperbot}/bin/paperbot";
        };

        # 3. Define a development shell
        devShells.default = pkgs.mkShell {
          packages = [ 
            (python.withPackages (ps: [ ps.pip ] ++ (with ps; propagatedBuildInputs self.packages.${system}.paperbot)))
          ];
        };
      });
}