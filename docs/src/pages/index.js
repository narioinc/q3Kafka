import React from 'react';
import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';
import Layout from '@theme/Layout';
import styles from './index.module.css';

const FEATURES = [
  {
    title: 'Real-Time Combat Telemetry',
    description:
      'Hooks player_die() directly inside qagamex86.dll to publish kills, deaths, weapons, 3D distances, gibs, airshots, awards, and powerups to Kafka.',
  },
  {
    title: 'Item Pickup Streaming',
    description:
      'Hooks Touch_Item() to stream weapon, ammo, health, armor, powerup, holdable, and CTF flag pickups with before/after player state.',
  },
  {
    title: 'Dynamic Bot Spawning',
    description:
      'Optionally consumes a Kafka "spawn" topic to spawn named bots (16-char names, custom or random bot type) with an 8-bot cap and TTL age expiry.',
  },
  {
    title: 'Zero-Dependency SSL/TLS',
    description:
      'Pure-C Kafka wire protocol (Produce v3 / Fetch v4) with statically linked mbedTLS 3.6.2. Supports PLAINTEXT, SSL CA verification, and mTLS.',
  },
];

export default function Home() {
  const logoImg = useBaseUrl('/img/q3kafka-logo.svg');
  const heroImg = useBaseUrl('/img/q3kafka-hero.svg');

  return (
    <Layout
      title="Quake III Arena Kafka Mod"
      description="Native Quake III Arena 1.32 telemetry and dynamic bot-spawning mod for Apache Kafka."
    >
      <header className={styles.heroBanner}>
        <div className="container">
          <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'center', gap: '1rem', marginBottom: '1.25rem' }}>
            <img src={logoImg} alt="q3kafka emblem" width={72} height={72} />
            <h1 className="hero__title" style={{ margin: 0 }}>q3kafka</h1>
          </div>
          <img
            src={heroImg}
            alt="q3kafka architecture overview"
            className={styles.heroImage}
          />
          <p className="hero__subtitle">
            Stream Quake III Arena deaths and item pickups to Apache Kafka — and spawn named bots directly from Kafka topics.
          </p>
          <div className={styles.buttons}>
            <Link className="button button--primary button--lg" to="/docs/installation">
              Install x86 Bundle
            </Link>
            <Link className="button button--secondary button--lg" to="/docs/intro">
              Read the Docs
            </Link>
            <Link
              className="button button--outline button--lg"
              href="https://github.com/narioinc/q3Kafka/releases/latest"
            >
              Download Latest Release
            </Link>
          </div>
        </div>
      </header>
      <main className={styles.features}>
        <div className="container">
          <div className="row">
            {FEATURES.map((item) => (
              <div key={item.title} className="col col--3 margin-bottom--lg">
                <div className={styles.featureCard}>
                  <h3>{item.title}</h3>
                  <p>{item.description}</p>
                </div>
              </div>
            ))}
          </div>
        </div>
      </main>
    </Layout>
  );
}
