//! A reporter.

// cspell: ignore commonmark emph setext

mod error;

pub use self::error::ReportError;
use crate::{
    ChatMessage, Error, Memory, TotalValueCalculator, chat_store::ChatStore,
    memory_store::MemoryStore, report_client::ReportClient,
};
use alloc::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use chrono::{DateTime, Utc};
use comrak::{
    Arena, Options, format_commonmark,
    nodes::{
        Ast, AstNode, LineColumn, ListDelimType, ListType, NodeCode, NodeHeading, NodeList,
        NodeTable, NodeValue, TableAlignment,
    },
    parse_document,
};
use core::{cell::RefCell, time::Duration};
use gigi::BrokerClient;
use mafty::{Contract, ContractId, Currency, Order, OrderFulfillment, Portfolio, Timer};
use rust_decimal::Decimal;
use std::collections::HashMap;
use tracing::info;

const EMPTY_SECTION: &str = "(none)";
const EMPTY_ACTIVITY: &str = "(no orders in the reporting window)";
const EMPTY_MEMORIES: &str = "(no memories recorded)";
const EMPTY_CONVERSATIONS: &str = "(no conversations recorded)";
const ACTIVITY_TABLE_HEADERS: [&str; 7] = [
    "Created", "Side", "Quantity", "Symbol", "Currency", "Type", "Outcome",
];
const ORIGIN: LineColumn = LineColumn { line: 1, column: 1 };
const MEMORY_LIMIT: usize = 64;
const MESSAGE_LIMIT: usize = 256;
const INITIAL_REPORT_DELAY: Duration = Duration::from_hours(1);

/// A reporter.
pub struct Reporter {
    broker: Arc<dyn BrokerClient + Send + Sync>,
    total_value_calculator: Arc<TotalValueCalculator>,
    memory_store: Arc<dyn MemoryStore + Send + Sync>,
    chat_store: Arc<dyn ChatStore + Send + Sync>,
    report_client: Arc<dyn ReportClient + Send + Sync>,
    timer: Arc<dyn Timer + Send + Sync>,
    interval: Duration,
    agents: BTreeSet<String>,
    chat_groups: BTreeSet<String>,
}

impl Reporter {
    /// Creates a reporter.
    #[allow(clippy::too_many_arguments)]
    pub const fn new(
        broker: Arc<dyn BrokerClient + Send + Sync>,
        total_value_calculator: Arc<TotalValueCalculator>,
        memory_store: Arc<dyn MemoryStore + Send + Sync>,
        chat_store: Arc<dyn ChatStore + Send + Sync>,
        report_client: Arc<dyn ReportClient + Send + Sync>,
        timer: Arc<dyn Timer + Send + Sync>,
        interval: Duration,
        agents: BTreeSet<String>,
        chat_groups: BTreeSet<String>,
    ) -> Self {
        Self {
            broker,
            total_value_calculator,
            memory_store,
            chat_store,
            report_client,
            timer,
            interval,
            agents,
            chat_groups,
        }
    }

    /// Runs the reporter loop.
    pub async fn run(&self) -> Result<(), Error> {
        info!(
            interval_seconds = self.interval.as_secs(),
            "starting reporter",
        );

        self.timer.sleep(INITIAL_REPORT_DELAY).await;

        loop {
            self.report().await?;
            self.timer.sleep(self.interval).await;
        }
    }

    async fn report(&self) -> Result<(), ReportError> {
        let now = self.timer.now().await;
        let portfolio = self.broker.portfolio().await?;
        let order_results = self.broker.order_results(now - self.interval, now).await?;

        let mut contract_ids = portfolio
            .positions()
            .keys()
            .copied()
            .chain(order_results.iter().map(|(order, _)| order.contract_id()))
            .collect::<Vec<_>>();

        contract_ids.sort();
        contract_ids.dedup();

        let contracts = self
            .broker
            .list_contracts(&contract_ids)
            .await?
            .into_iter()
            .map(|contract| (contract.id(), contract))
            .collect::<HashMap<_, _>>();

        let mut memories = BTreeMap::new();

        for agent in &self.agents {
            memories.insert(
                agent.clone(),
                self.memory_store
                    .list(agent, now - self.interval, MEMORY_LIMIT)
                    .await?,
            );
        }

        let mut conversations = BTreeMap::new();

        for name in &self.chat_groups {
            if let Some(id) = self.chat_store.find_group(name).await? {
                conversations.insert(
                    name.clone(),
                    self.chat_store
                        .messages_since(id, now - self.interval, MESSAGE_LIMIT)
                        .await?,
                );
            }
        }

        self.report_client
            .send(&build_report(
                now,
                self.interval,
                self.broker.paper().await?,
                &portfolio,
                &contracts,
                &self.total_value_calculator.total_values(&portfolio).await?,
                &order_results,
                &memories,
                &conversations,
            )?)
            .await?;

        Ok(())
    }
}

#[expect(clippy::too_many_arguments)]
fn build_report(
    now: DateTime<Utc>,
    interval: Duration,
    paper: bool,
    portfolio: &Portfolio,
    contracts: &HashMap<ContractId, Contract>,
    total_values: &BTreeMap<Currency, Decimal>,
    order_results: &[(Order, Result<OrderFulfillment, String>)],
    memories: &BTreeMap<String, Vec<Memory>>,
    conversations: &BTreeMap<String, Vec<ChatMessage>>,
) -> Result<String, ReportError> {
    let arena = Arena::new();
    let document = node(&arena, NodeValue::Document);

    document.extend([
        heading(&arena, 1, [text(&arena, "Hathaway report")]),
        metadata_list(&arena, now, paper, interval),
        heading(&arena, 2, [text(&arena, "Cash balances")]),
        currency_list(&arena, portfolio.cash()),
        heading(&arena, 2, [text(&arena, "Positions")]),
        position_list(&arena, portfolio, contracts)?,
        heading(&arena, 2, [text(&arena, "Total values")]),
        currency_list(&arena, total_values),
        heading(&arena, 2, [text(&arena, "Trading activity")]),
        activity_block(&arena, order_results, contracts)?,
        heading(&arena, 2, [text(&arena, "Memories")]),
    ]);
    document.extend(memory_section(&arena, memories));
    document.append(heading(&arena, 2, [text(&arena, "Conversations")]));
    document.extend(conversation_section(&arena, conversations));

    let mut buffer = String::new();
    format_commonmark(document, &serialize_options(), &mut buffer)
        .expect("writing to a string cannot fail");

    Ok(buffer)
}

fn metadata_list<'a>(
    arena: &'a Arena<'a>,
    now: DateTime<Utc>,
    paper: bool,
    interval: Duration,
) -> &'a AstNode<'a> {
    bullet_list(
        arena,
        [
            paragraph_text(arena, format!("Generated at: {}", now.to_rfc3339())),
            paragraph_text(
                arena,
                format!("Account type: {}", if paper { "paper" } else { "live" }),
            ),
            paragraph_text(
                arena,
                format!("Reporting window: {} hours", interval.as_secs() / 3600),
            ),
        ],
    )
}

fn currency_list<'a>(
    arena: &'a Arena<'a>,
    values: &BTreeMap<Currency, Decimal>,
) -> &'a AstNode<'a> {
    if values.is_empty() {
        return bullet_list(arena, [paragraph_text(arena, EMPTY_SECTION)]);
    }

    bullet_list(
        arena,
        values
            .iter()
            .map(|(currency, amount)| paragraph_text(arena, format!("{currency}: {amount}")))
            .collect::<Vec<_>>(),
    )
}

fn position_list<'a>(
    arena: &'a Arena<'a>,
    portfolio: &Portfolio,
    contracts: &HashMap<ContractId, Contract>,
) -> Result<&'a AstNode<'a>, ReportError> {
    if portfolio.positions().is_empty() {
        return Ok(bullet_list(arena, [paragraph_text(arena, EMPTY_SECTION)]));
    }

    Ok(bullet_list(
        arena,
        portfolio
            .positions()
            .iter()
            .map(|(contract_id, position)| {
                let contract = lookup_contract(contracts, *contract_id)?;

                Ok(paragraph_text(
                    arena,
                    format!(
                        "{symbol} ({currency}/{exchange}): quantity {quantity}, average cost {cost}",
                        symbol = contract.symbol(),
                        currency = contract.currency(),
                        exchange = contract.exchange(),
                        quantity = position.quantity(),
                        cost = position.average_cost(),
                    ),
                ))
            })
            .collect::<Result<Vec<_>, ReportError>>()?,
    ))
}

fn activity_block<'a>(
    arena: &'a Arena<'a>,
    order_results: &[(Order, Result<OrderFulfillment, String>)],
    contracts: &HashMap<ContractId, Contract>,
) -> Result<&'a AstNode<'a>, ReportError> {
    if order_results.is_empty() {
        return Ok(paragraph(
            arena,
            [emphasis(arena, [text(arena, EMPTY_ACTIVITY)])],
        ));
    }

    Ok(table(
        arena,
        ACTIVITY_TABLE_HEADERS.map(|header| text(arena, header)),
        order_results
            .iter()
            .map(|(order, result)| {
                let contract = lookup_contract(contracts, order.contract_id())?;

                Ok([
                    text(arena, order.created_at().to_rfc3339()),
                    text(arena, order.side().to_string()),
                    text(arena, order.quantity().to_string()),
                    text(arena, contract.symbol().to_owned()),
                    text(arena, contract.currency().to_string()),
                    text(arena, order.r#type().to_string()),
                    text(
                        arena,
                        match result {
                            Ok(fulfillment) => format!(
                                "filled {} @ {} (commission {} {})",
                                fulfillment.quantity(),
                                fulfillment.price(),
                                fulfillment.commission(),
                                fulfillment.commission_currency(),
                            ),
                            Err(message) => format!("failed: {message}"),
                        },
                    ),
                ])
            })
            .collect::<Result<Vec<_>, ReportError>>()?,
    ))
}

fn memory_section<'a>(
    arena: &'a Arena<'a>,
    agent_memories: &BTreeMap<String, Vec<Memory>>,
) -> Vec<&'a AstNode<'a>> {
    if agent_memories.values().all(Vec::is_empty) {
        return vec![paragraph(
            arena,
            [emphasis(arena, [text(arena, EMPTY_MEMORIES)])],
        )];
    }

    agent_memories
        .iter()
        .filter(|(_, memories)| !memories.is_empty())
        .flat_map(|(agent, memories)| {
            [heading(arena, 3, [code(arena, agent.clone())])]
                .into_iter()
                .chain(memories.iter().flat_map(|memory| {
                    [heading(arena, 4, [code(arena, memory.key().to_owned())])]
                        .into_iter()
                        .chain(parse_blocks(arena, memory.value()))
                }))
        })
        .collect()
}

fn conversation_section<'a>(
    arena: &'a Arena<'a>,
    channels: &BTreeMap<String, Vec<ChatMessage>>,
) -> Vec<&'a AstNode<'a>> {
    if channels.values().all(Vec::is_empty) {
        return vec![paragraph(
            arena,
            [emphasis(arena, [text(arena, EMPTY_CONVERSATIONS)])],
        )];
    }

    channels
        .iter()
        .filter(|(_, messages)| !messages.is_empty())
        .flat_map(|(channel, messages)| {
            [heading(arena, 3, [code(arena, channel.clone())])]
                .into_iter()
                .chain(messages.iter().flat_map(|message| {
                    [heading(
                        arena,
                        4,
                        [
                            text(arena, format!("{} ", message.created_at().to_rfc3339())),
                            code(arena, message.sender().to_owned()),
                        ],
                    )]
                    .into_iter()
                    .chain(parse_blocks(arena, message.content()))
                }))
        })
        .collect()
}

fn lookup_contract(
    contracts: &HashMap<ContractId, Contract>,
    contract_id: ContractId,
) -> Result<&Contract, ReportError> {
    contracts
        .get(&contract_id)
        .ok_or(ReportError::ContractNotFound(contract_id))
}

fn node<'a>(arena: &'a Arena<'a>, value: NodeValue) -> &'a AstNode<'a> {
    arena.alloc(AstNode::new(RefCell::new(Ast::new(value, ORIGIN))))
}

fn text<'a>(arena: &'a Arena<'a>, content: impl Into<String>) -> &'a AstNode<'a> {
    node(arena, NodeValue::Text(content.into().into()))
}

fn code<'a>(arena: &'a Arena<'a>, content: impl Into<String>) -> &'a AstNode<'a> {
    node(
        arena,
        NodeValue::Code(NodeCode {
            num_backticks: 1,
            literal: content.into(),
        }),
    )
}

fn paragraph<'a, I>(arena: &'a Arena<'a>, children: I) -> &'a AstNode<'a>
where
    I: IntoIterator<Item = &'a AstNode<'a>>,
{
    let node = node(arena, NodeValue::Paragraph);
    node.extend(children);
    node
}

fn paragraph_text<'a>(arena: &'a Arena<'a>, content: impl Into<String>) -> &'a AstNode<'a> {
    paragraph(arena, [text(arena, content)])
}

fn emphasis<'a, I>(arena: &'a Arena<'a>, children: I) -> &'a AstNode<'a>
where
    I: IntoIterator<Item = &'a AstNode<'a>>,
{
    let node = node(arena, NodeValue::Emph);
    node.extend(children);
    node
}

fn heading<'a, I>(arena: &'a Arena<'a>, level: u8, children: I) -> &'a AstNode<'a>
where
    I: IntoIterator<Item = &'a AstNode<'a>>,
{
    let node = node(
        arena,
        NodeValue::Heading(NodeHeading {
            level,
            setext: false,
            closed: false,
        }),
    );
    node.extend(children);
    node
}

fn bullet_list<'a, I>(arena: &'a Arena<'a>, items: I) -> &'a AstNode<'a>
where
    I: IntoIterator<Item = &'a AstNode<'a>>,
{
    let attributes = NodeList {
        list_type: ListType::Bullet,
        marker_offset: 0,
        padding: 2,
        start: 1,
        delimiter: ListDelimType::Period,
        bullet_char: b'-',
        tight: true,
        is_task_list: false,
    };
    let list = node(arena, NodeValue::List(attributes));

    for content in items {
        let item = node(arena, NodeValue::Item(attributes));
        item.append(content);
        list.append(item);
    }

    list
}

fn table<'a, H, R, C>(arena: &'a Arena<'a>, header: H, rows: R) -> &'a AstNode<'a>
where
    H: IntoIterator<Item = &'a AstNode<'a>>,
    R: IntoIterator<Item = C>,
    C: IntoIterator<Item = &'a AstNode<'a>>,
{
    let header = header.into_iter().collect::<Vec<_>>();
    let columns = header.len();
    let body = rows
        .into_iter()
        .map(|row| row.into_iter().collect::<Vec<_>>())
        .collect::<Vec<_>>();

    let table = node(
        arena,
        NodeValue::Table(Box::new(NodeTable {
            alignments: vec![TableAlignment::None; columns],
            num_columns: columns,
            num_rows: body.len() + 1,
            num_nonempty_cells: columns + body.iter().map(Vec::len).sum::<usize>(),
        })),
    );

    table.append(table_row(arena, true, header));
    for cells in body {
        table.append(table_row(arena, false, cells));
    }

    table
}

fn table_row<'a, C>(arena: &'a Arena<'a>, header: bool, cells: C) -> &'a AstNode<'a>
where
    C: IntoIterator<Item = &'a AstNode<'a>>,
{
    let row = node(arena, NodeValue::TableRow(header));

    for content in cells {
        let cell = node(arena, NodeValue::TableCell);
        cell.append(content);
        row.append(cell);
    }

    row
}

fn parse_blocks<'a>(arena: &'a Arena<'a>, source: &str) -> Vec<&'a AstNode<'a>> {
    let document = parse_document(arena, source, &serialize_options());
    let mut blocks = Vec::new();
    let mut next = document.first_child();

    while let Some(child) = next {
        next = child.next_sibling();
        child.detach();
        blocks.push(child);
    }

    blocks
}

fn serialize_options() -> Options<'static> {
    let mut options = Options::default();
    options.extension.table = true;
    options
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        TursoChatStore, TursoMemoryStore, report_client::StubReportClient,
        store::turso::create_test_database,
    };
    use gigi::StubBrokerClient;
    use mafty::{MarketData, OrderSide, OrderType, Position, StubTimer, TimeInForce};

    const AAPL_ID: ContractId = ContractId::new(1);
    const MSFT_ID: ContractId = ContractId::new(2);

    fn aapl_contract() -> Contract {
        Contract::restore(AAPL_ID, "AAPL".into(), Currency::Usd, "SMART".into())
    }

    fn msft_contract() -> Contract {
        Contract::restore(MSFT_ID, "MSFT".into(), Currency::Usd, "SMART".into())
    }

    #[expect(clippy::inconsistent_digit_grouping)]
    fn sample_cash() -> BTreeMap<Currency, Decimal> {
        [(Currency::Usd, Decimal::new(100_000_00, 2))].into()
    }

    fn sample_positions() -> BTreeMap<ContractId, Position> {
        [(
            AAPL_ID,
            Position::new(Decimal::new(10, 0), Decimal::new(15000, 2)),
        )]
        .into()
    }

    fn msft_order(side: OrderSide) -> Order {
        Order::restore(
            uuid::Uuid::nil(),
            MSFT_ID,
            side,
            OrderType::Market,
            Decimal::new(if matches!(side, OrderSide::Buy) { 5 } else { 3 }, 0),
            TimeInForce::FillOrKill,
            DateTime::parse_from_rfc3339("2026-05-15T10:00:00Z")
                .unwrap()
                .into(),
        )
    }

    struct Fixture {
        reporter: Reporter,
        report_client: Arc<StubReportClient>,
        memory_store: Arc<TursoMemoryStore>,
        chat_store: Arc<TursoChatStore>,
    }

    fn report_time() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-05-15T12:00:00Z")
            .unwrap()
            .into()
    }

    async fn create_fixture(stub: StubBrokerClient, interval: Duration) -> Fixture {
        create_fixture_with_times(stub, interval, vec![report_time(), report_time()]).await
    }

    async fn create_fixture_with_times(
        stub: StubBrokerClient,
        interval: Duration,
        times: Vec<DateTime<Utc>>,
    ) -> Fixture {
        let timer = Arc::new(StubTimer::new(times));
        let database = create_test_database().await;
        let memory_store = Arc::new(TursoMemoryStore::new(database.clone(), timer.clone()));
        let chat_store = Arc::new(TursoChatStore::new(database, timer.clone()));
        let report_client = Arc::new(StubReportClient::new());
        let broker: Arc<dyn BrokerClient + Send + Sync> = Arc::new(stub);

        Fixture {
            reporter: Reporter::new(
                broker.clone(),
                Arc::new(TotalValueCalculator::new(broker)),
                memory_store.clone(),
                chat_store.clone(),
                report_client.clone(),
                timer,
                interval,
                ["alpha".into()].into(),
                ["traders".into()].into(),
            ),
            report_client,
            memory_store,
            chat_store,
        }
    }

    #[tokio::test]
    async fn send_report_with_empty_portfolio() {
        let fixture = create_fixture(
            StubBrokerClient::new()
                .with_paper(true)
                .with_portfolio(Portfolio::new(Default::default(), Default::default())),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        fixture.reporter.report().await.unwrap();

        let sent = fixture.report_client.sent().await;

        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("(none)"));
        assert!(sent[0].contains("no orders in the reporting window"));
    }

    #[tokio::test]
    async fn send_report_with_positions_and_cash() {
        let fixture = create_fixture(
            StubBrokerClient::new()
                .with_paper(true)
                .with_portfolio(Portfolio::new(sample_cash(), sample_positions()))
                .with_contracts(vec![aapl_contract()])
                .with_market_data(AAPL_ID, MarketData::new(AAPL_ID, Utc::now())),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        fixture.reporter.report().await.unwrap();

        let sent = fixture.report_client.sent().await;

        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("AAPL"));
        assert!(sent[0].contains("USD: 100000.00"));
        assert!(sent[0].contains("Reporting window: 24 hours"));
    }

    #[tokio::test]
    async fn include_order_fulfillment_in_report() {
        let fixture = create_fixture(
            StubBrokerClient::new()
                .with_paper(true)
                .with_portfolio(Portfolio::new(sample_cash(), sample_positions()))
                .with_contracts(vec![aapl_contract(), msft_contract()])
                .with_market_data(AAPL_ID, MarketData::new(AAPL_ID, Utc::now()))
                .with_order_results(vec![(
                    msft_order(OrderSide::Buy),
                    Ok(OrderFulfillment::new(
                        Decimal::new(30000, 2),
                        Decimal::new(5, 0),
                        Decimal::new(125, 2),
                        Currency::Usd,
                    )),
                )]),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("MSFT"));
        assert!(report.contains("filled 5 @ 300.00"));
        assert!(report.contains("commission 1.25 USD"));
    }

    #[tokio::test]
    async fn include_order_failure_in_report() {
        let fixture = create_fixture(
            StubBrokerClient::new()
                .with_paper(true)
                .with_portfolio(Portfolio::new(sample_cash(), sample_positions()))
                .with_contracts(vec![aapl_contract(), msft_contract()])
                .with_market_data(AAPL_ID, MarketData::new(AAPL_ID, Utc::now()))
                .with_order_results(vec![(
                    msft_order(OrderSide::Sell),
                    Err("insufficient liquidity".into()),
                )]),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("MSFT"));
        assert!(report.contains("failed: insufficient liquidity"));
    }

    #[tokio::test]
    async fn include_memories_in_report() {
        let fixture = create_fixture(
            StubBrokerClient::new()
                .with_paper(true)
                .with_portfolio(Portfolio::new(Default::default(), Default::default())),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        fixture
            .memory_store
            .create("alpha", "earnings_run", "fade by day three")
            .await
            .unwrap();

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("### `alpha`"));
        assert!(report.contains("#### `earnings_run`"));
        assert!(report.contains("fade by day three"));
    }

    #[tokio::test]
    async fn report_no_memories_fallback() {
        let fixture = create_fixture(
            StubBrokerClient::new()
                .with_paper(true)
                .with_portfolio(Portfolio::new(Default::default(), Default::default())),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("no memories recorded"));
    }

    #[tokio::test]
    async fn exclude_memories_created_before_interval() {
        let fixture = create_fixture_with_times(
            StubBrokerClient::new()
                .with_paper(true)
                .with_portfolio(Portfolio::new(Default::default(), Default::default())),
            Duration::from_secs(24 * 60 * 60),
            vec![
                DateTime::parse_from_rfc3339("2026-05-10T12:00:00Z")
                    .unwrap()
                    .into(),
                report_time(),
            ],
        )
        .await;

        fixture
            .memory_store
            .create("alpha", "earnings_run", "fade by day three")
            .await
            .unwrap();

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("no memories recorded"));
        assert!(!report.contains("fade by day three"));
    }

    #[tokio::test]
    async fn include_conversations_in_report() {
        let fixture = create_fixture_with_times(
            StubBrokerClient::new()
                .with_paper(true)
                .with_portfolio(Portfolio::new(Default::default(), Default::default())),
            Duration::from_secs(24 * 60 * 60),
            vec![report_time(), report_time(), report_time()],
        )
        .await;

        let group_id = fixture.chat_store.create_group("traders").await.unwrap();
        fixture
            .chat_store
            .send_message(group_id, "trader_alpha", "scaling into AAPL on the dip")
            .await
            .unwrap();

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("## Conversations"));
        assert!(report.contains("### `traders`"));
        assert!(report.contains("`trader_alpha`"));
        assert!(report.contains("scaling into AAPL on the dip"));
    }

    #[tokio::test]
    async fn report_no_conversations_fallback() {
        let fixture = create_fixture(
            StubBrokerClient::new()
                .with_paper(true)
                .with_portfolio(Portfolio::new(Default::default(), Default::default())),
            Duration::from_secs(24 * 60 * 60),
        )
        .await;

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("no conversations recorded"));
    }

    #[tokio::test]
    async fn exclude_messages_sent_before_interval() {
        let fixture = create_fixture_with_times(
            StubBrokerClient::new()
                .with_paper(true)
                .with_portfolio(Portfolio::new(Default::default(), Default::default())),
            Duration::from_secs(24 * 60 * 60),
            vec![
                report_time(),
                DateTime::parse_from_rfc3339("2026-05-10T12:00:00Z")
                    .unwrap()
                    .into(),
                report_time(),
            ],
        )
        .await;

        let group_id = fixture.chat_store.create_group("traders").await.unwrap();
        fixture
            .chat_store
            .send_message(group_id, "trader_alpha", "stale chatter")
            .await
            .unwrap();

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("no conversations recorded"));
        assert!(!report.contains("stale chatter"));
    }

    #[tokio::test]
    async fn exclude_chat_group_not_configured() {
        let fixture = create_fixture_with_times(
            StubBrokerClient::new()
                .with_paper(true)
                .with_portfolio(Portfolio::new(Default::default(), Default::default())),
            Duration::from_secs(24 * 60 * 60),
            vec![
                report_time(),
                report_time(),
                report_time(),
                report_time(),
                report_time(),
            ],
        )
        .await;

        let traders = fixture.chat_store.create_group("traders").await.unwrap();
        let analysts = fixture.chat_store.create_group("analysts").await.unwrap();
        fixture
            .chat_store
            .send_message(traders, "trader_alpha", "scaling into AAPL on the dip")
            .await
            .unwrap();
        fixture
            .chat_store
            .send_message(analysts, "analyst_gamma", "rotating into bonds")
            .await
            .unwrap();

        fixture.reporter.report().await.unwrap();

        let report = fixture.report_client.sent().await[0].clone();

        assert!(report.contains("### `traders`"));
        assert!(report.contains("scaling into AAPL on the dip"));
        assert!(!report.contains("analysts"));
        assert!(!report.contains("rotating into bonds"));
    }

    mod snapshots {
        use super::*;
        use chrono::DateTime;
        use insta::assert_snapshot;
        use mafty::Contract;
        use uuid::Uuid;

        const AAPL: ContractId = ContractId::new(1);
        const MSFT: ContractId = ContractId::new(2);
        const TOYOTA: ContractId = ContractId::new(3);
        const INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

        fn fixed_now() -> DateTime<Utc> {
            DateTime::parse_from_rfc3339("2026-05-15T12:00:00Z")
                .unwrap()
                .into()
        }

        fn fixed_order_time() -> DateTime<Utc> {
            DateTime::parse_from_rfc3339("2026-05-15T03:00:00Z")
                .unwrap()
                .into()
        }

        fn fixed_uuid(value: u128) -> Uuid {
            Uuid::from_u128(value)
        }

        fn contract(id: ContractId, symbol: &str, currency: Currency, exchange: &str) -> Contract {
            Contract::restore(id, symbol.into(), currency, exchange.into())
        }

        fn contracts() -> HashMap<ContractId, Contract> {
            [
                contract(AAPL, "AAPL", Currency::Usd, "SMART"),
                contract(MSFT, "MSFT", Currency::Usd, "SMART"),
                contract(TOYOTA, "7203", Currency::Jpy, "TSEJ"),
            ]
            .into_iter()
            .map(|contract| (contract.id(), contract))
            .collect()
        }

        fn order(
            uuid: u128,
            contract_id: ContractId,
            side: OrderSide,
            r#type: OrderType,
            quantity: Decimal,
        ) -> Order {
            Order::restore(
                fixed_uuid(uuid),
                contract_id,
                side,
                r#type,
                quantity,
                TimeInForce::Day,
                fixed_order_time(),
            )
        }

        #[test]
        fn build_report_with_empty_portfolio() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    true,
                    &Portfolio::new(Default::default(), Default::default()),
                    &Default::default(),
                    &Default::default(),
                    &[],
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                )
                .unwrap()
            );
        }

        #[test]
        #[expect(clippy::inconsistent_digit_grouping)]
        fn build_report_with_positions_and_cash() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    false,
                    &Portfolio::new(
                        [
                            (Currency::Usd, Decimal::new(125_000_00, 2)),
                            (Currency::Jpy, Decimal::new(8_000_000, 0)),
                        ]
                        .into(),
                        [
                            (
                                AAPL,
                                Position::new(Decimal::new(10, 0), Decimal::new(15000, 2))
                            ),
                            (
                                TOYOTA,
                                Position::new(Decimal::new(200, 0), Decimal::new(2800, 0))
                            ),
                        ]
                        .into(),
                    ),
                    &contracts(),
                    &[
                        (Currency::Usd, Decimal::new(126_600_00, 2)),
                        (Currency::Jpy, Decimal::new(8_580_000, 0)),
                    ]
                    .into(),
                    &[],
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                )
                .unwrap()
            );
        }

        #[test]
        #[expect(clippy::inconsistent_digit_grouping)]
        fn build_report_with_fulfilled_order() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    false,
                    &Portfolio::new(
                        [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                        Default::default(),
                    ),
                    &contracts(),
                    &[(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                    &[(
                        order(
                            0x0000_0000_0000_0001,
                            MSFT,
                            OrderSide::Buy,
                            OrderType::Market,
                            Decimal::new(5, 0),
                        ),
                        Ok(OrderFulfillment::new(
                            Decimal::new(30000, 2),
                            Decimal::new(5, 0),
                            Decimal::new(125, 2),
                            Currency::Usd,
                        )),
                    )],
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                )
                .unwrap()
            );
        }

        #[test]
        #[expect(clippy::inconsistent_digit_grouping)]
        fn build_report_with_failed_order() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    false,
                    &Portfolio::new(
                        [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                        Default::default(),
                    ),
                    &contracts(),
                    &[(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                    &[(
                        order(
                            0x0000_0000_0000_0002,
                            MSFT,
                            OrderSide::Sell,
                            OrderType::Limit {
                                price: Decimal::new(30500, 2),
                            },
                            Decimal::new(3, 0),
                        ),
                        Err("insufficient liquidity".into()),
                    )],
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                )
                .unwrap()
            );
        }

        #[test]
        #[expect(clippy::inconsistent_digit_grouping)]
        fn build_report_with_mixed_orders_and_positions() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    false,
                    &Portfolio::new(
                        [
                            (Currency::Usd, Decimal::new(75_000_00, 2)),
                            (Currency::Jpy, Decimal::new(2_500_000, 0)),
                        ]
                        .into(),
                        [
                            (
                                AAPL,
                                Position::new(Decimal::new(10, 0), Decimal::new(15000, 2))
                            ),
                            (
                                TOYOTA,
                                Position::new(Decimal::new(200, 0), Decimal::new(2800, 0))
                            ),
                        ]
                        .into(),
                    ),
                    &contracts(),
                    &[
                        (Currency::Usd, Decimal::new(76_500_00, 2)),
                        (Currency::Jpy, Decimal::new(3_060_000, 0)),
                    ]
                    .into(),
                    &[
                        (
                            order(
                                0x0000_0000_0000_0003,
                                AAPL,
                                OrderSide::Buy,
                                OrderType::Market,
                                Decimal::new(10, 0),
                            ),
                            Ok(OrderFulfillment::new(
                                Decimal::new(15000, 2),
                                Decimal::new(10, 0),
                                Decimal::new(250, 2),
                                Currency::Usd,
                            )),
                        ),
                        (
                            order(
                                0x0000_0000_0000_0004,
                                MSFT,
                                OrderSide::Sell,
                                OrderType::Limit {
                                    price: Decimal::new(30500, 2),
                                },
                                Decimal::new(3, 0),
                            ),
                            Err("insufficient liquidity".into()),
                        ),
                    ],
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                )
                .unwrap()
            );
        }

        #[test]
        #[expect(clippy::inconsistent_digit_grouping)]
        fn build_report_with_memories() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    false,
                    &Portfolio::new(
                        [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                        Default::default(),
                    ),
                    &contracts(),
                    &[(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                    &[],
                    &BTreeMap::from([
                        (
                            "alpha".into(),
                            vec![
                                Memory::restore(
                                    "earnings_run".into(),
                                    "fade by day three".into(),
                                    DateTime::parse_from_rfc3339("2026-05-15T09:30:00Z")
                                        .unwrap()
                                        .into(),
                                ),
                                Memory::restore(
                                    "macro_outlook".into(),
                                    "- watch FOMC minutes\n- copper rolling over".into(),
                                    DateTime::parse_from_rfc3339("2026-05-14T18:00:00Z")
                                        .unwrap()
                                        .into(),
                                ),
                            ],
                        ),
                        (
                            "beta".into(),
                            vec![Memory::restore(
                                "earnings_run".into(),
                                "rotates into staples".into(),
                                DateTime::parse_from_rfc3339("2026-05-15T08:00:00Z")
                                    .unwrap()
                                    .into(),
                            )],
                        ),
                    ]),
                    &BTreeMap::new(),
                )
                .unwrap()
            );
        }

        #[test]
        #[expect(clippy::inconsistent_digit_grouping)]
        fn build_report_with_conversations() {
            assert_snapshot!(
                build_report(
                    fixed_now(),
                    INTERVAL,
                    false,
                    &Portfolio::new(
                        [(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                        Default::default(),
                    ),
                    &contracts(),
                    &[(Currency::Usd, Decimal::new(100_000_00, 2))].into(),
                    &[],
                    &BTreeMap::new(),
                    &BTreeMap::from([
                        (
                            "analysts".into(),
                            vec![ChatMessage::restore(
                                fixed_uuid(0x0000_0000_0000_0010),
                                "analyst_gamma".into(),
                                "hello world".into(),
                                DateTime::parse_from_rfc3339("2026-05-15T08:00:00Z")
                                    .unwrap()
                                    .into(),
                            )],
                        ),
                        (
                            "traders".into(),
                            vec![
                                ChatMessage::restore(
                                    fixed_uuid(0x0000_0000_0000_0020),
                                    "trader_alpha".into(),
                                    "scaling into AAPL on the dip".into(),
                                    DateTime::parse_from_rfc3339("2026-05-15T09:30:00Z")
                                        .unwrap()
                                        .into(),
                                ),
                                ChatMessage::restore(
                                    fixed_uuid(0x0000_0000_0000_0021),
                                    "trader_beta".into(),
                                    "- trimming MSFT\n- watching FOMC minutes".into(),
                                    DateTime::parse_from_rfc3339("2026-05-15T10:15:00Z")
                                        .unwrap()
                                        .into(),
                                ),
                            ],
                        ),
                    ]),
                )
                .unwrap()
            );
        }
    }
}
