use super::{
    DecodeError,
    common::{decode_timestamp, encode_timestamp},
};
use crate::grpc::proto;
use piccat_core::NewsArticle;

impl From<NewsArticle> for proto::NewsArticle {
    fn from(article: NewsArticle) -> Self {
        Self {
            provider: article.provider().into(),
            headline: article.headline().into(),
            body: article.body().into(),
            time: Some(encode_timestamp(article.time())),
        }
    }
}

impl TryFrom<proto::NewsArticle> for NewsArticle {
    type Error = DecodeError;

    fn try_from(message: proto::NewsArticle) -> Result<Self, Self::Error> {
        Ok(Self::new(
            message.provider,
            message.headline,
            message.body,
            decode_timestamp(message.time.ok_or(DecodeError::MissingField("time"))?)?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test::sample_time;

    #[test]
    fn round_trip() {
        let article = NewsArticle::new(
            "DJNL".into(),
            "Headline".into(),
            "Body".into(),
            sample_time(),
        );

        assert_eq!(
            NewsArticle::try_from(proto::NewsArticle::from(article.clone())).unwrap(),
            article,
        );
    }

    #[test]
    fn round_trip_empty_strings() {
        let article = NewsArticle::new(String::new(), String::new(), String::new(), sample_time());

        assert_eq!(
            NewsArticle::try_from(proto::NewsArticle::from(article.clone())).unwrap(),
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
            DecodeError::MissingField("time"),
        );
    }
}
