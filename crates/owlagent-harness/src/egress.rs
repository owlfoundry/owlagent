use std::collections::BTreeSet;

use url::Url;

pub(crate) struct Denied;

pub(crate) fn checked_url(raw: &str, hosts: Option<&BTreeSet<String>>) -> Result<Url, Denied> {
    let url = Url::parse(raw).map_err(|_| Denied)?;
    // Check the original authority too: the parser normalizes empty userinfo away.
    let (_, authority) = raw.split_once("://").ok_or(Denied)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || authority
            .split(['/', '?', '#'])
            .next()
            .is_none_or(|authority| authority.is_empty() || authority.contains('@'))
        || raw.contains('\\')
        || raw.chars().any(char::is_control)
        || url
            .host_str()
            .is_none_or(|host| hosts.is_some_and(|hosts| !hosts.contains(host)))
    {
        return Err(Denied);
    }
    Ok(url)
}

pub(crate) fn redirect(
    previous: &Url,
    location: &str,
    hosts: Option<&BTreeSet<String>>,
) -> Result<Url, Denied> {
    if location.contains('\\') || location.chars().any(char::is_control) {
        return Err(Denied);
    }
    let next = if location.starts_with("//") {
        checked_url(&format!("{}:{location}", previous.scheme()), hosts)?
    } else if Url::parse(location).is_ok() {
        checked_url(location, hosts)?
    } else {
        let url = previous.join(location).map_err(|_| Denied)?;
        checked_url(url.as_str(), hosts)?
    };
    if previous.scheme() == "https" && next.scheme() != "https" {
        return Err(Denied);
    }
    Ok(next)
}
