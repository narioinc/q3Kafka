// @ts-check
import { themes as prismThemes } from 'prism-react-renderer';

/** @type {import('@docusaurus/types').Config} */
const config = {
  title: 'q3kafka',
  tagline: 'Native Quake III Arena 1.32 Telemetry & Dynamic Bot-Spawning Mod for Apache Kafka',
  favicon: 'img/q3kafka-logo.svg',

  url: 'https://narioinc.github.io',
  baseUrl: '/q3Kafka/',

  organizationName: 'narioinc',
  projectName: 'q3Kafka',

  onBrokenLinks: 'throw',
  markdown: {
    hooks: {
      onBrokenMarkdownLinks: 'warn',
    },
  },

  i18n: {
    defaultLocale: 'en',
    locales: ['en'],
  },

  presets: [
    [
      'classic',
      /** @type {import('@docusaurus/preset-classic').Options} */
      ({
        docs: {
          sidebarPath: './sidebars.js',
          editUrl: 'https://github.com/narioinc/q3Kafka/tree/main/docs/',
        },
        blog: false,
        theme: {
          customCss: './src/css/custom.css',
        },
      }),
    ],
  ],

  themeConfig:
    /** @type {import('@docusaurus/preset-classic').ThemeConfig} */
    ({
      colorMode: {
        defaultMode: 'dark',
        disableSwitch: false,
        respectPrefersColorScheme: false,
      },
      navbar: {
        title: 'q3kafka',
        logo: {
          alt: 'q3kafka Logo',
          src: 'img/q3kafka-logo.svg',
        },
        items: [
          {
            type: 'docSidebar',
            sidebarId: 'guideSidebar',
            position: 'left',
            label: 'Documentation',
          },
          {
            to: '/docs/installation',
            label: 'Install',
            position: 'left',
          },
          {
            to: '/docs/configuration',
            label: 'Configuration',
            position: 'left',
          },
          {
            to: '/docs/bot-spawning',
            label: 'Bot Spawning',
            position: 'left',
          },
          {
            href: 'https://github.com/narioinc/q3Kafka/releases/latest',
            label: 'Releases (x86)',
            position: 'right',
          },
          {
            href: 'https://github.com/narioinc/q3Kafka',
            label: 'GitHub',
            position: 'right',
          },
        ],
      },
      footer: {
        style: 'dark',
        logo: {
          alt: 'q3kafka Logo',
          src: 'img/q3kafka-logo.svg',
          width: 48,
          height: 48,
        },
        links: [
          {
            title: 'Guides',
            items: [
              { label: 'Introduction', to: '/docs/intro' },
              { label: 'Installation', to: '/docs/installation' },
              { label: 'Configuration', to: '/docs/configuration' },
              { label: 'Running Quake 3', to: '/docs/running' },
            ],
          },
          {
            title: 'Features',
            items: [
              { label: 'Event Schemas', to: '/docs/events-and-schemas' },
              { label: 'Dynamic Bot Spawning', to: '/docs/bot-spawning' },
              { label: 'Troubleshooting', to: '/docs/troubleshooting' },
            ],
          },
          {
            title: 'Project',
            items: [
              { label: 'GitHub Repository', href: 'https://github.com/narioinc/q3Kafka' },
              { label: 'x86 Release Bundles', href: 'https://github.com/narioinc/q3Kafka/releases' },
            ],
          },
        ],
        copyright: `Copyright © ${new Date().getFullYear()} q3kafka contributors. Built with Docusaurus.`,
      },
      prism: {
        theme: prismThemes.github,
        darkTheme: prismThemes.dracula,
        additionalLanguages: ['bash', 'json', 'properties', 'ini', 'batch'],
      },
    }),
};

export default config;
