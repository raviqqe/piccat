use super::ConversionError;
use crate::proto;
use hathaway::NewsArticle;

impl TryFrom<NewsArticle> for proto::NewsArticle {
    type Error = ConversionError;

    fn try_from(article: NewsArticle) -> Result<Self, Self::Error> {
        Ok(Self {
            provider: article.provider().into(),
            headline: article.headline().into(),
            body: article.body().into(),
            time: Some(article.time().try_into()?),
        })
    }
}

impl TryFrom<proto::NewsArticle> for NewsArticle {
    type Error = ConversionError;

    fn try_from(message: proto::NewsArticle) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message.provider,
            message.headline,
            message.body,
            message
                .time
                .ok_or(ConversionError::MissingField("news_article.time"))?
                .try_into()?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};

    #[test]
    fn round_trip() {
        let article = NewsArticle::new(
            "DJNL".into(),
            "Headline".into(),
            "Body".into(),
            Utc.with_ymd_and_hms(2025, 1, 15, 16, 0, 0).unwrap(),
        );

        assert_eq!(
            NewsArticle::try_from(proto::NewsArticle::try_from(article.clone()).unwrap()).unwrap(),
            article,
        );
    }

    #[test]
    fn round_trip_empty_strings() {
        let article = NewsArticle::new(
            String::new(),
            String::new(),
            String::new(),
            Utc.with_ymd_and_hms(2025, 1, 15, 16, 0, 0).unwrap(),
        );

        assert_eq!(
            NewsArticle::try_from(proto::NewsArticle::try_from(article.clone()).unwrap()).unwrap(),
            article,
        );
    }

    #[test]
    fn reject_missing_time() {
        assert_eq!(
            NewsArticle::try_from(proto::NewsArticle {
                provider: "DJNL".into(),
                headline: "Headline".into(),
                body: "Body".into(),
                time: None,
            })
            .unwrap_err(),
            ConversionError::MissingField("news_article.time"),
        );
    }
}
