# Use concrete options at custom URL-handler boundaries

`storage::store_from_url_opts` accepts generic option iterators, but the URL registry stores
trait-object closures whose argument type must be concrete. Custom handlers receive owned
`HashMap<String, String>` options so their lifetimes and types do not depend on the caller's
iterator. The default object-store parser can still receive the original iterator.

`UrlExt::is_presigned` recognizes HTTP(S) URLs through case-insensitive query keys used by storage
providers: AWS and Cloudflare R2's `X-Amz-Signature`, Azure SAS's `sp`, Google's
`X-Goog-Credential`, Alibaba's `X-OSS-Credential`, and `X-Databricks-Signature`. This selects direct
HTTP fetching with the supplied URL and query intact. These keys identify a routing heuristic;
they do not validate a signature.

References: [AWS query authentication](https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html),
[Cloudflare R2](https://developers.cloudflare.com/r2/api/s3/presigned-urls/),
[Azure SAS](https://learn.microsoft.com/en-us/rest/api/storageservices/create-user-delegation-sas),
[Google signatures](https://cloud.google.com/storage/docs/authentication/signatures), and
[Alibaba OSS](https://www.alibabacloud.com/help/en/oss/user-guide/upload-files-using-presigned-urls).

Source: [`storage.rs`](../../default-engine/src/storage.rs), `HandlerClosure` and
`store_from_url_opts`; [`lib.rs`](../../default-engine/src/lib.rs), `UrlExt::is_presigned`.
