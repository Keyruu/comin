{
  runTest,
  pkgs,
  cominModule,
  comin,
}:
let
  inherit (pkgs) lib;
  work = "/var/lib/manifest-fixture";
  profile = "/nix/var/nix/profiles/system-profiles/comin";
  copyRoot = "/var/lib/comin-manifest/gcroots/last-built-generation";
  # RFC 8032 test vector, never a deployment key.
  publicKey = "fixture:11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo=";
  signingKey = pkgs.writeText "manifest-fixture-key" ''
    fixture:nWGxne/9WmC6hEr0kuwsxERJxWl7MmkZcDusAxyuf2DXWpgBgrEKt9VL/tPJZAc6DuFy89qmIyWvAhpo9wdRGg==
  '';
  fixtureCert =
    name:
    pkgs.runCommand "manifest-fixture-${name}-tls" { nativeBuildInputs = [ pkgs.openssl ]; } ''
      mkdir -p "$out"
      openssl req -x509 -newkey rsa:2048 -noenc -days 36500 -subj '/CN=publisher' \
        -addext 'subjectAltName=DNS:publisher' -keyout "$out/key.pem" -out "$out/cert.pem"
    '';
  trusted = fixtureCert "trusted";
  untrusted = fixtureCert "untrusted";

  base = runTest {
    hostPkgs = pkgs;
    node.pkgs = pkgs;
    name = "manifest-deploy";
    # The driver names both releases; neither is allowed into the target image.
    includeTestScriptReferences = false;
    nodes.publisher = { };
    nodes.target =
      { config, pkgs, ... }:
      let
        checkedCopy = pkgs.writeShellScriptBin "nix" ''
          set -eu
          if [ "$1" != --extra-experimental-features ] || [ "$3" != copy ]; then
            echo "unexpected Comin nix command: $*" >&2
            exit 1
          fi
          ${lib.getExe config.nix.package} "$@"
          # Run a collection before Comin can install the profile. A plain
          # symlink without a Nix-registered root must not pass this check.
          ${config.nix.package}/bin/nix-store --gc --print-roots | grep -Fx '${copyRoot} -> '"''${!#}"
          ${config.nix.package}/bin/nix-store --gc
          ${config.nix.package}/bin/nix-store --check-validity "''${!#}"
        '';
      in
      {
        imports = [ cominModule ];
        virtualisation = {
          useBootLoader = true;
          mountHostNixStore = false;
          diskSize = 4096;
        };
        boot.loader = {
          grub.enable = true;
          timeout = 0;
        };
        environment.etc."manifest-release".text = lib.mkDefault "baseline";
        environment.systemPackages = [ pkgs.jq ];
        security.pki.certificateFiles = [ "${trusted}/cert.pem" ];
        services.journald.storage = "persistent";
        nix.settings = {
          require-sigs = true;
          trusted-public-keys = lib.mkForce [ publicKey ];
          substituters = lib.mkForce [ ];
          narinfo-cache-negative-ttl = 0;
          narinfo-cache-positive-ttl = 0;
        };
        systemd.services.comin.path = lib.mkBefore [ checkedCopy ];
        services.comin = {
          enable = true;
          package = comin;
          buildAttemptsLimit = 1;
          manifest = {
            url = "https://publisher/release.json";
            cacheUrl = "https://publisher/cache";
            pollInterval = 2;
            operation = "switch";
          };
        };
      };
  };
  release =
    marker:
    (base.extend {
      modules = [ { nodes.target.environment.etc."manifest-release".text = marker; } ];
    }).nodes.target.system.build.toplevel;
  first = release "first";
  second = release "second";
in
base.extend {
  modules = [
    {
      nodes.publisher = {
        virtualisation = {
          diskSize = 4096;
          additionalPaths = [
            first
            second
          ];
        };
        nix.settings.experimental-features = [ "nix-command" ];
        networking.firewall.allowedTCPPorts = [ 443 ];
        systemd.tmpfiles.rules = [
          "d ${work} 0755 root root -"
          "L ${work}/tls.crt - - - - ${trusted}/cert.pem"
          "L ${work}/tls.key - - - - ${trusted}/key.pem"
        ];
        services.nginx = {
          enable = true;
          virtualHosts.publisher = {
            onlySSL = true;
            sslCertificate = "${work}/tls.crt";
            sslCertificateKey = "${work}/tls.key";
            root = work;
            locations."= /release.json".extraConfig = ''
              default_type application/json;
              add_header Cache-Control no-store;
            '';
          };
        };
      };

      testScript = ''
        import json
        import shlex

        work = "${work}"
        profile = "${profile}"
        first = "${first}"
        second = "${second}"
        missing = "/nix/store/00000000000000000000000000000000-nixos-system-missing"
        no_release = f"test ! -e {profile} && grep -Fx baseline /etc/manifest-release"

        def publish(path, digit, hostname="target"):
            manifest = json.dumps(dict(version=1, hostname=hostname, rev=digit * 40,
                                       store_path=path, updated_at="2026-01-01T00:00:00Z"))
            publisher.succeed(f"printf '%s' {shlex.quote(manifest)} > {work}/pending; mv {work}/pending {work}/release.json")

        def status_contains(text):
            target.wait_until_succeeds(f"comin status | grep -F -- {shlex.quote(text)}", timeout=60)

        def copy_failed(rev):
            target.wait_until_succeeds(
                "comin status --json | jq -e --arg rev " + rev * 40 +
                " '.builder.generation | .source.manifest.rev == $rev and .build_status == \"failed\"'",
                timeout=60,
            )

        def active(marker, path):
            return f'test "$(readlink -f {profile})" = {path} && grep -Fx {marker} /etc/manifest-release'

        def deployment_count(path):
            journal = target.succeed("journalctl -u comin --no-pager -o cat")
            return journal.count(f"running '{path}/bin/switch-to-configuration switch'")

        publisher.start()
        publisher.wait_for_unit("nginx.service")
        for marker, path in [("first", first), ("second", second)]:
            publisher.succeed(f"nix-store --realise --add-root {work}/{marker} --indirect {path}")
        publisher.succeed(f"nix store sign --recursive --key-file ${signingKey} {first} {second}")
        publisher.succeed(f"nix copy --to 'file://{work}/cache?compression=zstd&compression-level=1' {first} {second}")
        second_narinfo = f"{work}/cache/{second.split('/')[-1].split('-')[0]}.narinfo"

        target.start(allow_reboot=True)
        target.wait_for_unit("comin.service")
        target.wait_until_succeeds("comin status && test -d /var/lib/comin-manifest", timeout=60)
        target.succeed("test ! -e /var/lib/comin")
        target.fail(f"nix-store --check-validity {first}")
        target.fail(f"nix-store --check-validity {second}")

        with subtest("Suspension and first copy through a registered GC root"):
            target.succeed("comin suspend")
            publish(first, "1")
            status_contains("Revision " + "1" * 40)
            target.succeed(no_release)
            target.succeed("comin resume")
            target.wait_until_succeeds(active("first", first), timeout=120)
            assert deployment_count(first) == 1

        with subtest("Wrong hostname, untrusted TLS, unsigned output and missing path never switch"):
            publish(second, "2", hostname="other")
            status_contains("does not match this node")
            target.succeed(active("first", first))

            for ext, name in [("crt", "cert.pem"), ("key", "key.pem")]:
                publisher.succeed(f"ln -sfn ${untrusted}/{name} {work}/tls.{ext}")
            publisher.succeed(f"cp {second_narinfo} {work}/signed.narinfo; sed -i '/^Sig: /d' {second_narinfo}")
            publisher.succeed("systemctl reload nginx")
            publish(second, "3")
            status_contains("certificate signed by unknown authority")
            target.succeed(active("first", first))
            for ext, name in [("crt", "cert.pem"), ("key", "key.pem")]:
                publisher.succeed(f"ln -sfn ${trusted}/{name} {work}/tls.{ext}")
            publisher.succeed("systemctl reload nginx")
            copy_failed("3")
            target.fail(f"nix-store --check-validity {second}")
            target.succeed(active("first", first))

            publish(missing, "4")
            copy_failed("4")
            target.succeed(active("first", first))
            publisher.succeed(f"mv {work}/signed.narinfo {second_narinfo}")

        with subtest("Restart reconciliation and valid update through the signed cache"):
            publish(first, "5")
            target.reboot()
            target.wait_for_unit("comin.service")
            status_contains("Revision " + "5" * 40)
            target.succeed(active("first", first))
            assert deployment_count(first) == 1
            publish(second, "6")
            target.wait_until_succeeds(active("second", second), timeout=120)
            assert deployment_count(second) == 1
            target.succeed(f"nix-store --gc; nix-store --check-validity {first} {second}")
            target.succeed(f"ls -l {profile}-*-link | grep -F ' -> {first}'")
            publish(second, "7")
            status_contains("Revision " + "7" * 40)
            assert deployment_count(second) == 1

        with subtest("Packaged daemon neither uses Git nor evaluates or builds locally"):
            target.succeed("test ! -e /var/lib/comin-manifest/repository")
            journal = target.succeed("journalctl -u comin --no-pager -o cat")
            assert "nix-command copy --from https://publisher/cache" in journal
            forbidden = ["nix-instantiate", "nix-build", " derivation show ", " eval --", " build --", "git clone", "unexpected Comin nix command"]
            assert not any(command in journal for command in forbidden), journal
      '';
    }
  ];
}
