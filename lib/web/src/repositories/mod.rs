use crate::AppState;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

mod content_negotiation;
mod data;
mod optimize;
mod protocol;
mod query;
mod service_description;
mod sparql_query_params;
mod update;

pub fn create_repositories_routes() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(query::handle_query_get, query::handle_query_post))
        .routes(routes!(
            update::handle_update_get,
            update::handle_update_post
        ))
        .routes(routes!(data::handle_data_post))
        .routes(routes!(optimize::handle_optimize_post))
}
