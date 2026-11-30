const React = require('react');

const CompLibrary = require('../../core/CompLibrary.js');

const MarkdownBlock = CompLibrary.MarkdownBlock; /* Used to read markdown */
const Container = CompLibrary.Container;
const GridBlock = CompLibrary.GridBlock;

class HomeSplash extends React.Component {
  render() {
    const {siteConfig, language = ''} = this.props;
    const {baseUrl, docsUrl} = siteConfig;
    const docsPart = `${docsUrl ? `${docsUrl}/` : ''}`;
    const langPart = `${language ? `${language}/` : ''}`;
    const docUrl = doc => `${baseUrl}${docsPart}${langPart}${doc}`;

    const SplashContainer = props => (
      <div className="homeContainer">
        <div className="homeSplashFade">
          <div className="wrapper homeWrapper">{props.children}</div>
        </div>
      </div>
    );

    const ProjectTitle = props => (
      <div>
        <img src={props.img_src} alt="Liftbridge" id="logo" />
        <h1 className="index-tagline">{siteConfig.tagline}</h1>
      </div>
    );

    const PromoSection = props => (
      <div className="section promoSection">
        <div className="promoRow">
          <div className="pluginRowBlock">{props.children}</div>
        </div>
      </div>
    );

    const Button = props => (
      <div className="pluginWrapper buttonWrapper">
        <a className="button" href={props.href} target={props.target}>
          {props.children}
        </a>
      </div>
    );

    return (
      <SplashContainer>
        <div className="inner">
          <ProjectTitle siteConfig={siteConfig} img_src={`${baseUrl}img/liftbridge_full.png`} />
          <PromoSection>
          <a
            className="button index-cta-button"
            href={docUrl('quick-start.html')}>
            Get Started
          </a>
          <a
            className="button index-cta-button"
            href={docUrl('faq.html')}>
            FAQ
          </a>
          </PromoSection>
          <h3>
            <a href="https://docs.google.com/forms/d/e/1FAIpQLSfWWigEE9AxGJG6HvIg1rFeAyuY9Jrosq7UgQTj_Nj15Bq1wQ/viewform">Learn more</a> about available commercial support and consulting services.
          </h3>
        </div>
      </SplashContainer>
    );
  }
}

class Index extends React.Component {
  render() {
    const {config: siteConfig, language = ''} = this.props;
    const {baseUrl} = siteConfig;

    const Block = props => (
      <Container
        padding={['bottom', 'top']}
        id={props.id}
        className={props.className}
        background={props.background}>
        <GridBlock
          align={props.align}
          contents={props.children}
          layout={props.layout}
        />
      </Container>
    );

    const UseCases = () => (
      <Block className="navy-background" align="left">
        {[
          {
            content:
              '<p class="use-case">Telemetry at scale: metrics, logs, traces and events from many sources into durable streams, delivered to storage and analytics</p>' +
              '<p class="use-case">AI agents: a durable, replayable record of what agents see and do, for debugging, evaluation, audit and memory</p>' +
              '<p class="use-case">Physical AI: sensor and episode data from robots, vehicles and machines, landed as training and analytics datasets</p>' +
              '<p class="use-case">IoT and industrial data: sensors, PLCs and edge gateways, partitioned by device or site and fanned out</p>' +
              '<p class="use-case">Event-driven systems: change data between services for materialized views, caches, indexes and audit trails</p>' +
              '<p class="use-case">Lakehouse ingestion: streams landed as Parquet and Iceberg tables for analytics and machine learning</p>',
            image: `${baseUrl}img/use_cases.svg`,
            imageAlign: 'right',
            title: 'Use Cases',
          },
        ]}
      </Block>
    );

    const Features = () => (
      <Block layout="threeColumn" align="center">
        {[
          {
            content: 'Ingest into durable streams and deliver them anywhere with ' +
                     'native pipelines and connectors, in the same binary. Every ' +
                     'connector is open source and free (in development).<br><br>',
            image: `${baseUrl}img/nats.png`,
            imageAlign: 'top',
            title: 'Pipelines and Connectors',
          },
          {
            content: 'Stream replication provides high availability and durability ' +
                     'of messages. Clustering and partitioning provides ' +
                     'horizontal scalability for streams and their consumers.<br><br>' ,
            image: `${baseUrl}img/scalability.png`,
            imageAlign: 'top',
            title: 'Fault-Tolerant and Scalable',
          },
          {
            content: 'No heavy or unwieldy dependencies like ZooKeeper or the JVM. ' +
                     'Liftbridge is a single static binary with NATS embedded. ' +
                     'It has a simple gRPC-based API which makes it quick to implement ' +
                     'client libraries.<br><br>',
            image: `${baseUrl}img/zen.png`,
            imageAlign: 'top',
            title: 'Supremely Simple',
          },
          {
            content: 'Consumer groups balance a stream\'s partitions across ' +
                     'consumers, track their positions, and fail over ' +
                     'automatically.<br><br>',
            image: `${baseUrl}img/asterisk.png`,
            imageAlign: 'top',
            title: 'Consumer Groups',
          },
          {
            content: 'Messages can have a key set on them for key-value semantics ' +
                     'and other arbitrary headers, making Liftbridge a great choice ' +
                     'for transaction write-ahead logs.<br><br>',
            image: `${baseUrl}img/key_value.png`,
            imageAlign: 'top',
            title: 'Key-Value and Header Support',
          },
          {
            content: 'In addition to retention policies based on time and data ' +
                     'volume, Liftbridge supports log compaction by key. This ' +
                     'means the server retains only the latest value for a given key.<br><br>',
            image: `${baseUrl}img/log_retention.png`,
            imageAlign: 'top',
            title: 'Log Retention and Compaction',
          },
        ]}
      </Block>
    );

    return (
      <div>
        <HomeSplash siteConfig={siteConfig} language={language} />
        <div className="mainContainer">
          <Features />
        </div>
        <UseCases />
      </div>
    );
  }
}

module.exports = Index;
