//! A report client backed by AWS SES.

use super::{ReportClient, ReportClientError};
use async_trait::async_trait;
use aws_sdk_sesv2::{
    Client,
    error::SdkError,
    operation::send_email::SendEmailError,
    types::{Body, Content, Destination, EmailContent, Message},
};
use aws_smithy_http_client::{
    Builder,
    tls::{self, rustls_provider::CryptoMode},
};
use comrak::{Options, markdown_to_html};
use core::fmt::Debug;

const CHARACTER_SET: &str = "UTF-8";

/// A report client backed by AWS SES.
#[derive(Debug)]
pub struct AwsReportClient {
    client: Client,
    subject: String,
    sender: String,
    recipient: String,
}

impl AwsReportClient {
    /// Creates a client.
    pub async fn try_new(
        subject: String,
        sender: String,
        recipient: String,
    ) -> Result<Self, ReportClientError> {
        Ok(Self {
            client: Client::new(
                &aws_config::defaults(aws_config::BehaviorVersion::latest())
                    .http_client(
                        Builder::new()
                            .tls_provider(tls::Provider::Rustls(CryptoMode::AwsLc))
                            .build_https(),
                    )
                    .load()
                    .await,
            ),
            subject,
            sender,
            recipient,
        })
    }
}

#[async_trait]
impl ReportClient for AwsReportClient {
    async fn send(&self, report: &str) -> Result<(), ReportClientError> {
        self.client
            .send_email()
            .from_email_address(&self.sender)
            .destination(Destination::builder().to_addresses(&self.recipient).build())
            .content(
                EmailContent::builder()
                    .simple(
                        Message::builder()
                            .subject(
                                Content::builder()
                                    .charset(CHARACTER_SET)
                                    .data(&self.subject)
                                    .build()?,
                            )
                            .body(
                                Body::builder()
                                    .text(
                                        Content::builder()
                                            .charset(CHARACTER_SET)
                                            .data(report)
                                            .build()?,
                                    )
                                    .html(
                                        Content::builder()
                                            .charset(CHARACTER_SET)
                                            .data(render_html(report))
                                            .build()?,
                                    )
                                    .build(),
                            )
                            .build(),
                    )
                    .build(),
            )
            .send()
            .await?;

        Ok(())
    }
}

fn render_html(markdown: &str) -> String {
    let mut options = Options::default();
    options.extension.table = true;
    markdown_to_html(markdown, &options)
}

impl From<aws_sdk_sesv2::error::BuildError> for ReportClientError {
    fn from(error: aws_sdk_sesv2::error::BuildError) -> Self {
        Self::new(error)
    }
}

impl<R: Debug + Send + Sync + 'static> From<SdkError<SendEmailError, R>> for ReportClientError {
    fn from(error: SdkError<SendEmailError, R>) -> Self {
        Self::new(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn create_client() {
        AwsReportClient::try_new(
            "Pickat agent".into(),
            "ops@example.com".into(),
            "alice@example.com".into(),
        )
        .await
        .unwrap();
    }

    mod render_html {
        use super::super::render_html;

        #[test]
        fn render_heading() {
            assert_eq!(render_html("# Title\n"), "<h1>Title</h1>\n");
        }

        #[test]
        fn render_bullet_list() {
            assert_eq!(
                render_html("- one\n- two\n"),
                "<ul>\n<li>one</li>\n<li>two</li>\n</ul>\n",
            );
        }

        #[test]
        fn render_table() {
            assert!(render_html("| a | b |\n| --- | --- |\n| 1 | 2 |\n").contains("<table>"));
        }

        #[test]
        fn render_empty() {
            assert_eq!(render_html(""), "");
        }
    }
}
