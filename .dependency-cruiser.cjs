/** @type {import('dependency-cruiser').IConfiguration} */
module.exports = {
  forbidden: [
    {
      name: "no-circular",
      severity: "error",
      comment: "Circular dependencies break modularity and complicate reasoning.",
      from: {},
      to: {
        circular: true,
      },
    },
    {
      name: "domain-no-external-or-workspace-deps",
      severity: "error",
      comment:
        "modules/domain must stay pure: no imports from apps, other modules, or npm packages.",
      from: {
        path: "^modules/domain/src",
        pathNot: "\\.(test|spec)\\.ts$",
      },
      to: {
        path: "(^apps/|^modules/(?!domain/)|(^|/)node_modules/)",
      },
    },
    {
      name: "domain-no-node-io",
      severity: "error",
      comment:
        "modules/domain must not depend on Node.js I/O modules. Inject ports from outer layers.",
      from: {
        path: "^modules/domain/src",
        pathNot: "\\.(test|spec)\\.ts$",
      },
      to: {
        path: "^(node:)?(fs|http|http2|https|net|tls|dns|dgram|child_process|worker_threads|cluster|os|stream)(/|$)",
      },
    },
    {
      name: "modules-cannot-import-apps",
      severity: "error",
      comment: "Dependency direction is apps/* -> modules/* -> modules/domain.",
      from: {
        path: "^modules/",
      },
      to: {
        path: "^apps/",
      },
    },
    {
      name: "no-apps-importing-apps",
      severity: "error",
      comment: "Deployable apps must remain decoupled from each other.",
      from: {
        path: "^apps/([^/]+)/",
      },
      to: {
        path: "^apps/",
        pathNot: "^apps/$1/",
      },
    },
    {
      name: "no-direct-http-outside-security-egress",
      severity: "error",
      comment:
        "Outbound HTTP must go through modules/security-egress (SSRF guard + DNS pinning).",
      from: {
        path: "^(apps|modules)/[^/]+/src",
        pathNot: "^modules/security-egress/",
      },
      to: {
        path: "((^|/)node_modules/(\\.pnpm/)?undici(/|@|$)|^(node:)?(http|http2|https)(/|$))",
      },
    },
  ],
  options: {
    doNotFollow: {
      path: "(^|/)node_modules/",
    },
    exclude: {
      path: "(^|/)dist/|(^|/)coverage/|\\.test\\.ts$|\\.spec\\.ts$",
    },
    tsPreCompilationDeps: true,
    tsConfig: {
      fileName: "tsconfig.base.json",
    },
  },
};