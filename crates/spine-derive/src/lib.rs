use proc_macro::TokenStream;
use quote::{format_ident, quote, quote_spanned};
use syn::{
    Attribute, Expr, GenericArgument, Ident, ItemStruct, LitStr, Path, PathArguments, Result,
    Token, Type, parenthesized,
    parse::{Parse, ParseStream},
    parse_macro_input,
    punctuated::Punctuated,
    spanned::Spanned,
    token::Comma,
};

enum FromSpineArg {
    Str(LitStr),
    Path(Path),
    Named(LitStr),
}

struct FromSpineArgs {
    app_name: FromSpineArg,
    per_producer_consumer_timers: bool,
    /// `Some(true)` session, `Some(false)` live, `None` unset.
    session_start: Option<bool>,
    on_lap: Option<Path>,
}

impl Parse for FromSpineArg {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        if input.is_empty() {
            return Err(syn::Error::new(input.span(), r#"expected `from_spine("...")`"#));
        }

        // #[from_spine("app")]
        if input.peek(LitStr) {
            let s: LitStr = input.parse()?;
            return Ok(Self::Str(s));
        }

        // #[from_spine(name = "app")]
        if input.peek(Ident) {
            let ident: Ident = input.parse()?;
            if input.peek(Token![=]) {
                input.parse::<Token![=]>()?;
                let s: LitStr = input.parse()?;
                if ident == "name" {
                    return Ok(Self::Named(s));
                }
                return Err(syn::Error::new_spanned(ident, r#"expected `name = "..."`"#));
            }
            // #[from_spine(path_like)]
            // We already consumed one ident; parse the full path starting from it.
            // Reconstruct a Path by parsing the rest (optional).
            // Easiest: put ident back by building a Path from scratch.
            let mut segments = syn::punctuated::Punctuated::new();
            segments.push(syn::PathSegment::from(ident));
            // Allow `::more::segments`
            while input.peek(Token![::]) {
                input.parse::<Token![::]>()?;
                let seg: Ident = input.parse()?;
                segments.push(syn::PathSegment::from(seg));
            }
            let p = Path { leading_colon: None, segments };
            return Ok(Self::Path(p));
        }

        // Fallback: a full Path (e.g., starting with ::)
        let p: Path = input.parse()?;
        Ok(Self::Path(p))
    }
}

impl FromSpineArg {
    fn as_tokens(&self) -> proc_macro2::TokenStream {
        match self {
            Self::Str(s) | Self::Named(s) => quote! { #s },
            Self::Path(p) => quote! { stringify!(#p) },
        }
    }
}

impl Parse for FromSpineArgs {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let app_name: FromSpineArg = input.parse()?;
        let mut per_producer_consumer_timers = false;
        let mut session_start = None;
        let mut on_lap = None;

        while input.peek(Token![,]) {
            input.parse::<Token![,]>()?;
            if input.is_empty() {
                break;
            }

            let ident: Ident = input.parse()?;
            if ident == "per_producer_consumer_timers" {
                per_producer_consumer_timers = true;
                continue;
            }

            if ident == "consumer_timers" {
                input.parse::<Token![=]>()?;
                let value: LitStr = input.parse()?;
                match value.value().as_str() {
                    "consumer" => per_producer_consumer_timers = false,
                    "per_producer" |
                    "producer_consumer" |
                    "per_producer_consumer" |
                    "per_producer_consumer_pair" => per_producer_consumer_timers = true,
                    _ => {
                        return Err(syn::Error::new_spanned(
                            value,
                            r#"expected "consumer" or "per_producer_consumer""#,
                        ));
                    }
                }
                continue;
            }

            if ident == "on_lap" {
                input.parse::<Token![=]>()?;
                on_lap = Some(input.parse()?);
                continue;
            }

            if ident == "start" {
                input.parse::<Token![=]>()?;
                let value: LitStr = input.parse()?;
                session_start = match value.value().as_str() {
                    "session" => Some(true),
                    "live" => Some(false),
                    _ => {
                        return Err(syn::Error::new_spanned(
                            value,
                            r#"expected "live" or "session""#,
                        ));
                    }
                };
                continue;
            }

            return Err(syn::Error::new_spanned(
                ident,
                "expected `per_producer_consumer_timers`, `consumer_timers = \"...\"`, `start = \"...\"` or `on_lap = path`",
            ));
        }

        Ok(Self { app_name, per_producer_consumer_timers, session_start, on_lap })
    }
}

fn get_queue_config(
    attrs: &[Attribute],
    mut session_start: Option<bool>,
) -> (bool, Option<Expr>, bool, Option<Expr>, bool, Option<bool>) {
    let mut is_gather = false;
    let mut size_expr: Option<Expr> = None;
    let mut is_spmc = false;
    let mut mtu_expr: Option<Expr> = None;
    let mut gather_with_args = false;

    for attr in attrs {
        if attr.path().is_ident("queue") {
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("gather") {
                    is_gather = true;
                    if meta.input.peek(syn::token::Paren) {
                        let content;
                        parenthesized!(content in meta.input);
                        let _: proc_macro2::TokenStream = content.parse()?;
                        gather_with_args = true;
                    }
                    return Ok(());
                }
                if meta.path.is_ident("size") {
                    let content;
                    parenthesized!(content in meta.input);
                    let lit: Expr = content.parse()?;
                    size_expr = Some(lit);
                    return Ok(());
                }
                if meta.path.is_ident("flavour") {
                    let content;
                    parenthesized!(content in meta.input);
                    let s: LitStr = content.parse()?;
                    is_spmc = s.value() == "spmc";
                    return Ok(());
                }
                if meta.path.is_ident("start") {
                    let content;
                    parenthesized!(content in meta.input);
                    let s: LitStr = content.parse()?;
                    session_start = match s.value().as_str() {
                        "session" => Some(true),
                        "live" => Some(false),
                        _ => {
                            return Err(
                                meta.error(r#"expected `start("live")` or `start("session")`"#)
                            )
                        }
                    };
                    return Ok(());
                }
                if meta.path.is_ident("mtu") {
                    let content;
                    parenthesized!(content in meta.input);
                    let lit: Expr = content.parse()?;
                    mtu_expr = Some(lit);
                    return Ok(());
                }
                Err(meta.error("unrecognized repr"))
            })
            .expect("couldn't parse attr");
        }
    }

    (is_gather, size_expr, is_spmc, mtu_expr, gather_with_args, session_start)
}
/// Generate a spine struct plus consumers/producers, config, and the
/// `FluxSpine` impl.
///
/// Macro options:
/// - `#[from_spine("app")]`: default consumer timers are per consumer/message.
/// - `#[from_spine("app", per_producer_consumer_timers)]`: consumer timers are
///   split by producer tile, consumer tile, and message type.
/// - `#[from_spine("app", start = "session")]`: every queue is
///   `start("session")` unless marked `start("live")`.
/// - `#[from_spine("app", on_lap = report)]`: calls `report(queue_field_name)`
///   with a `&'static str` on automatic broadcast or collaborative recovery.
///   `gather_into` also reports laps on dcache queues. Explicit dcache reads
///   return `DCacheRead::SpedPast` to the caller without invoking the callback.
///
/// Queue attributes (`#[queue(..)]` on `SpineQueue<T>` fields):
/// - `size(..)`: queue capacity (default `2usize.pow(15)`).
/// - `flavour("spmc")`: SPMC queue instead of MPMC.
/// - `mtu(..)`: dcache-backed queue with the given max frame size.
/// - `start("session")`: a consumer's first read starts where the queue was
///   when this process opened the spine, at most half the ring back; meant for
///   one-shot start-up messages. `start("live")`: at the producer's next write.
///   A tile overrides it with `SpineAdapter::set_start`. The default is the
///   spine's `start`, else live for a broadcast consumer and count 0 for a
///   collaborative group. A group's start is set by its first reader.
/// - `gather`: drain this queue into a `BlobCache` via the generated
///   `GatherQueues` impl; every gathered type must implement
///   `HasVersionedLeaves` and the crate needs a direct `flux-gather`
///   dependency. A boundary orders only its own producer thread's messages and
///   rings are independent, so drain once more after a boundary before
///   flushing.
#[allow(clippy::too_many_lines)]
#[proc_macro_attribute]
pub fn from_spine(attr: TokenStream, item: TokenStream) -> TokenStream {
    let args = parse_macro_input!(attr as FromSpineArgs);
    let app_name_tokens = args.app_name.as_tokens();
    let per_producer_consumer_timers = args.per_producer_consumer_timers;
    let spine_session_start = args.session_start;
    let on_lap = args.on_lap;
    // ─── 1. parse the annotated struct ────────────────────────────────────
    let input: ItemStruct = parse_macro_input!(item);
    let struct_ident = &input.ident;
    let consumers_ident = format_ident!("{}Consumers", struct_ident);
    let producers_ident = format_ident!("{}Producers", struct_ident);

    // ─── 2. collect per-field info ────────────────────────────────────────
    let mut consumer_fields = Punctuated::<_, Comma>::new();
    let mut producer_fields = Punctuated::<_, Comma>::new();
    let mut consumer_init = Punctuated::<_, Comma>::new();
    let mut producer_init = Punctuated::<_, Comma>::new();

    let mut as_ref_impls = Vec::<proc_macro2::TokenStream>::new();
    let mut as_mut_impls = Vec::<proc_macro2::TokenStream>::new();
    let mut spine_as_ref_impls = Vec::<proc_macro2::TokenStream>::new();
    let mut gather_fields = Vec::new();
    let mut message_types = Vec::<proc_macro2::TokenStream>::new();
    let mut ffi_check_items = Vec::<proc_macro2::TokenStream>::new();

    for field in &input.fields {
        let field_ident = field.ident.as_ref().expect("named field required");

        // recognise Queue<T>
        if let Type::Path(tp) = &field.ty &&
            tp.path.segments.last().is_some_and(|s| s.ident == "SpineQueue") &&
            let PathArguments::AngleBracketed(args) = &tp.path.segments[0].arguments &&
            let Some(GenericArgument::Type(inner_ty)) = args.args.first()
        {
            message_types.push(quote! {
                ::flux::utils::short_typename::<#inner_ty>().to_string()
            });

            let check_fn = format_ident!("_ffi_check_{}_{}", struct_ident, field_ident);
            let inner_ty_span = inner_ty.span();
            ffi_check_items
                .push(quote_spanned! { inner_ty_span => fn #check_fn(var: *const #inner_ty); });

            let (is_gather, _size_expr_opt, _is_spmc, mtu_expr, gather_with_args, session_start) =
                get_queue_config(&field.attrs, spine_session_start);
            let attach_consumer = |attach: proc_macro2::TokenStream| {
                let callback = on_lap.as_ref().filter(|_| mtu_expr.is_none());
                if session_start.is_none() && callback.is_none() {
                    return quote! { #field_ident : #attach };
                }
                let start = session_start.map(|session| {
                    let position = if session { quote! { Session } } else { quote! { Live } };
                    quote! { c.inner.set_start(::flux::communication::queue::StartPosition::#position); }
                });
                let register = callback.map(|path| {
                    quote! { c.inner.set_on_lap(|| #path(stringify!(#field_ident))); }
                });
                quote! {
                    #field_ident : {
                        let mut c = #attach;
                        #start
                        #register
                        c
                    }
                }
            };

            if gather_with_args {
                return syn::Error::new_spanned(field_ident, "expected `gather`")
                    .to_compile_error()
                    .into();
            }
            if is_gather {
                gather_fields.push((field_ident, inner_ty, mtu_expr.is_some()));
            }

            if mtu_expr.is_some() {
                // ── dcache-backed queue ───────────────────────────────────
                let dcache_ident = format_ident!("{}_dcache", field_ident);

                consumer_fields.push(quote! {
                    pub #field_ident : ::flux::spine::SpineDCacheConsumer<#inner_ty>
                });
                producer_fields.push(quote! {
                    pub #field_ident : ::flux::spine::SpineProducerWithDCache<#inner_ty>
                });

                if per_producer_consumer_timers {
                    consumer_init.push(attach_consumer(quote! {
                        ::flux::spine::SpineDCacheConsumer::attach_with_producer_timers::<_, #struct_ident, _>(
                            &spine.base_dir,
                            tile,
                            spine.#field_ident,
                            spine.#dcache_ident,
                            spine.tile_info.clone(),
                        )
                    }));
                } else {
                    consumer_init.push(attach_consumer(quote! {
                        ::flux::spine::SpineDCacheConsumer::attach::<_, #struct_ident, _>(
                            &spine.base_dir, tile, spine.#field_ident, spine.#dcache_ident)
                    }));
                }
                producer_init.push(quote! {
                    #field_ident : ::flux::spine::SpineProducerWithDCache::new(
                        spine.#field_ident, spine.#dcache_ident)
                });

                as_ref_impls.push(quote! {
                    impl AsRef<::flux::spine::SpineProducer<::flux::spine::DCacheMsg<#inner_ty>>>
                        for #producers_ident
                    {
                        fn as_ref(&self) -> &::flux::spine::SpineProducer<::flux::spine::DCacheMsg<#inner_ty>> {
                            self.#field_ident.as_ref()
                        }
                    }
                    impl AsRef<::flux::spine::SpineProducerWithDCache<#inner_ty>>
                        for #producers_ident
                    {
                        fn as_ref(&self) -> &::flux::spine::SpineProducerWithDCache<#inner_ty> {
                            &self.#field_ident
                        }
                    }
                });

                as_mut_impls.push(quote! {
                    impl AsMut<::flux::spine::SpineDCacheConsumer<#inner_ty>>
                        for #consumers_ident
                    {
                        fn as_mut(&mut self) -> &mut ::flux::spine::SpineDCacheConsumer<#inner_ty> {
                            &mut self.#field_ident
                        }
                    }
                    impl AsRef<::flux::spine::SpineDCacheConsumer<#inner_ty>>
                        for #consumers_ident
                    {
                        fn as_ref(&self) -> &::flux::spine::SpineDCacheConsumer<#inner_ty> {
                            &self.#field_ident
                        }
                    }
                });

                spine_as_ref_impls.push(quote! {
                    impl AsRef<::flux::spine::SpineQueue<::flux::spine::DCacheMsg<#inner_ty>>>
                        for #struct_ident
                    {
                        fn as_ref(&self) -> &::flux::spine::SpineQueue<::flux::spine::DCacheMsg<#inner_ty>> {
                            &self.#field_ident
                        }
                    }
                    impl ::flux::spine::HasDCacheQueue<#inner_ty> for #struct_ident {
                        fn dcache_queue_and_ptr(
                            &self,
                        ) -> (
                            ::flux::spine::SpineQueue<::flux::spine::DCacheMsg<#inner_ty>>,
                            ::flux::utils::DCachePtr,
                        ) {
                            (self.#field_ident, self.#dcache_ident)
                        }
                    }
                });
            } else {
                // ── standard queue ────────────────────────────────────────
                consumer_fields
                    .push(quote! { pub #field_ident : ::flux::spine::SpineConsumer<#inner_ty> });
                producer_fields
                    .push(quote! { pub #field_ident : ::flux::spine::SpineProducer<#inner_ty> });

                if per_producer_consumer_timers {
                    consumer_init.push(attach_consumer(quote! {
                        ::flux::spine::SpineConsumer::attach_with_producer_timers::<_, #struct_ident, _>(
                            &spine.base_dir,
                            tile,
                            spine.#field_ident,
                            spine.tile_info.clone(),
                        )
                    }));
                } else {
                    consumer_init.push(attach_consumer(quote! {
                        ::flux::spine::SpineConsumer::attach_with_tile_info::<_, #struct_ident, _>(
                            &spine.base_dir,
                            tile,
                            spine.#field_ident,
                            spine.tile_info.clone(),
                        )
                    }));
                }
                producer_init.push(quote! {
                    #field_ident : ::flux::communication::queue::Producer::from(spine.#field_ident)
                });

                as_ref_impls.push(quote! {
                    impl AsRef<::flux::spine::SpineProducer<#inner_ty>> for #producers_ident {
                        fn as_ref(&self)->&::flux::spine::SpineProducer<#inner_ty>{ &self.#field_ident }
                    }
                });

                spine_as_ref_impls.push(quote! {
                    impl AsRef<::flux::spine::SpineQueue<#inner_ty>> for #struct_ident {
                        fn as_ref(&self) -> &::flux::spine::SpineQueue<#inner_ty> { &self.#field_ident }
                    }
                });

                as_mut_impls.push(quote! {
                    impl AsMut<::flux::spine::SpineConsumer<#inner_ty>> for #consumers_ident {
                        fn as_mut(&mut self)->&mut ::flux::spine::SpineConsumer<#inner_ty>{
                            &mut self.#field_ident
                        }
                    }
                    impl AsRef<::flux::spine::SpineConsumer<#inner_ty>> for #consumers_ident {
                        fn as_ref(&self)->&::flux::spine::SpineConsumer<#inner_ty>{
                            &self.#field_ident
                        }
                    }
                });
            }
        } else if let Type::Path(tp) = &field.ty &&
            let Some(last_seg) = tp.path.segments.last() &&
            let PathArguments::AngleBracketed(args) = &last_seg.arguments &&
            let Some(GenericArgument::Type(inner_ty)) = args.args.first()
        {
            let check_fn = format_ident!("_ffi_check_{}_{}", struct_ident, field_ident);
            let inner_ty_span = inner_ty.span();
            ffi_check_items
                .push(quote_spanned! { inner_ty_span => fn #check_fn(var: *const #inner_ty); });
        }
    }

    let mut gather_passes = Vec::<proc_macro2::TokenStream>::new();
    for (field_ident, inner_ty, is_dcache) in gather_fields {
        let inner_ty_span = inner_ty.span();
        if is_dcache {
            let report_lap =
                on_lap.as_ref().map(|path| quote! { #path(stringify!(#field_ident)); });
            gather_passes.push(quote_spanned! { inner_ty_span =>
                adapter.consume_with_dcache_internal_message(
                    |_: &::flux::timing::InternalMessage<#inner_ty>, _payload: &[u8]| {},
                    |r, _| match r {
                        ::flux::spine::DCacheRead::Ok((m, ())) | ::flux::spine::DCacheRead::NoRef(m) | ::flux::spine::DCacheRead::Lost(m) => cache.push(&m),
                        ::flux::spine::DCacheRead::SpedPast => { #report_lap }
                    },
                );
            });
        } else {
            gather_passes.push(quote_spanned! { inner_ty_span =>
                adapter.consume_internal_message(
                    |m: &mut ::flux::timing::InternalMessage<#inner_ty>, _| cache.push(&*m),
                );
            });
        }
    }
    let gather_impl = if gather_passes.is_empty() {
        None
    } else {
        Some(quote! {
            impl ::flux_gather::GatherQueues for #struct_ident {
                fn gather_into(
                    adapter: &mut ::flux::spine::SpineAdapter<Self>,
                    cache: &mut ::flux_gather::BlobCache,
                ) {
                    #(#gather_passes)*
                }
            }
        })
    };

    // ---- Build `new_with_base_dir` body as explicit let-bindings ----
    // This allows dcache queue fields to destructure a tuple (queue, dcache_ptr)
    // while non-dcache fields remain single-binding.
    let mut new_let_stmts: Vec<proc_macro2::TokenStream> = Vec::new();
    let mut new_struct_field_names: Vec<proc_macro2::TokenStream> = Vec::new();
    let mut config_fields: Vec<proc_macro2::TokenStream> = Vec::new();
    let mut config_defaults: Vec<proc_macro2::TokenStream> = Vec::new();
    new_struct_field_names.push(quote! { base_dir });

    for field in &input.fields {
        let field_ident = field.ident.as_ref().expect("named field required for new method");

        //TODO: @gd this is so cursed
        if field_ident == "tile_info" {
            new_let_stmts.push(quote! {
                let tile_info = ::flux::communication::ShmemData::open_or_init_with_base_dir(
                    &base_dir,
                    &format!("{}{}", #app_name_tokens, path_suffix),
                    || Default::default(),
                ).expect("couldn't open or init tile info shmem");
            });
            new_struct_field_names.push(quote! { tile_info });
        } else if let Type::Path(tp) = &field.ty {
            if tp.path.segments.last().is_some_and(|s| s.ident == "SpineQueue") {
                let (_is_gather, size_expr_opt, is_spmc, mtu_expr_opt, _gather_with_args, _) =
                    get_queue_config(&field.attrs, spine_session_start);
                let size_arg = size_expr_opt
                    .map_or_else(|| quote! { 2usize.pow(15) }, |expr| quote! { #expr });
                let queue_type = if is_spmc {
                    quote! { ::flux::communication::queue::QueueType::SPMC }
                } else {
                    quote! { ::flux::communication::queue::QueueType::MPMC }
                };
                if let Some(mtu_expr) = mtu_expr_opt {
                    let dcache_ident = format_ident!("{}_dcache", field_ident);
                    config_fields.push(quote! {
                        pub #field_ident: ::flux::spine::DCacheQueueParams
                    });
                    config_defaults.push(quote! {
                        #field_ident: ::flux::spine::DCacheQueueParams { size: #size_arg, mtu: #mtu_expr }
                    });
                    new_let_stmts.push(quote! {
                        let (#field_ident, #dcache_ident) =
                            ::flux::communication::shmem_queue_dcache_with_base_dir(
                                &base_dir,
                                &format!("{}{}", #app_name_tokens, path_suffix),
                                config.#field_ident.size,
                                config.#field_ident.mtu,
                                #queue_type,
                            );
                    });
                    new_struct_field_names.push(quote! { #field_ident });
                    new_struct_field_names.push(quote! { #dcache_ident });
                } else {
                    config_fields.push(quote! {
                        pub #field_ident: ::flux::spine::QueueParams
                    });
                    config_defaults.push(quote! {
                        #field_ident: ::flux::spine::QueueParams { size: #size_arg }
                    });
                    new_let_stmts.push(quote! {
                        let #field_ident = ::flux::communication::shmem_queue_with_base_dir(
                            &base_dir,
                            &format!("{}{}", #app_name_tokens, path_suffix),
                            config.#field_ident.size,
                            #queue_type,
                        );
                    });
                    new_struct_field_names.push(quote! { #field_ident });
                }
            } else {
                new_let_stmts.push(quote! { let #field_ident = Default::default(); });
                new_struct_field_names.push(quote! { #field_ident });
            }
        } else {
            new_let_stmts.push(quote! { let #field_ident = Default::default(); });
            new_struct_field_names.push(quote! { #field_ident });
        }
    }

    let config_ident = format_ident!("{}Config", struct_ident);

    let generated_new_method_token_stream = quote! {
        pub fn new(path_suffix: Option<&str>) -> Self {
            Self::new_with_base_dir(::flux::utils::directories::local_share_dir(), path_suffix)
        }
        pub fn new_with_config(path_suffix: Option<&str>, config: #config_ident) -> Self {
            Self::new_with_base_dir_and_config(::flux::utils::directories::local_share_dir(), path_suffix, config)
        }
        pub fn new_with_base_dir<D: AsRef<std::path::Path>>(base_dir: D, path_suffix: Option<&str>) -> Self {
            Self::new_with_base_dir_and_config(base_dir, path_suffix, #config_ident::default())
        }
        pub fn new_with_base_dir_and_config<D: AsRef<std::path::Path>>(
            base_dir: D,
            path_suffix: Option<&str>,
            config: #config_ident,
        ) -> Self {
            let path_suffix = path_suffix.unwrap_or(&"");
            let base_dir = base_dir.as_ref().to_path_buf();
            #(#new_let_stmts)*
            Self { #(#new_struct_field_names),* }
        }
    };

    // Reconstruct the input struct without #[queue] attributes on its fields.
    // For SpineQueue fields with `mtu`, also inject a `{field}_dcache: DCachePtr`
    // field.
    let input_attrs = &input.attrs;
    let vis = &input.vis;
    let struct_ident = &input.ident;
    let generics_decl = &input.generics;

    let reconstructed_fields = match &input.fields {
        syn::Fields::Named(fields_named) => {
            let mut all_fields: Vec<proc_macro2::TokenStream> = Vec::new();
            for f in &fields_named.named {
                let attrs = f.attrs.iter().filter(|a| !a.path().is_ident("queue"));
                let fvis = &f.vis;
                let ident = &f.ident;
                let colon_token = &f.colon_token;
                let ty = &f.ty;

                // For dcache queue fields, rewrite SpineQueue<T> → SpineQueue<DCacheMsg<T>>
                // and inject the private dcache handle field immediately after.
                if let Type::Path(tp) = ty &&
                    tp.path.segments.last().is_some_and(|s| s.ident == "SpineQueue") &&
                    let PathArguments::AngleBracketed(ref targs) =
                        tp.path.segments.last().unwrap().arguments &&
                    let Some(GenericArgument::Type(inner_ty)) = targs.args.first()
                {
                    let (_, _, _, mtu_opt, _, _) = get_queue_config(&f.attrs, spine_session_start);
                    if mtu_opt.is_some() {
                        let dcache_ident = format_ident!("{}_dcache", ident.as_ref().unwrap());
                        let new_ty = quote! {
                            ::flux::spine::SpineQueue<::flux::spine::DCacheMsg<#inner_ty>>
                        };
                        all_fields.push(quote! { #(#attrs)* #fvis #ident #colon_token #new_ty });
                        all_fields.push(quote! { #dcache_ident: ::flux::utils::DCachePtr });
                    } else {
                        all_fields.push(quote! { #(#attrs)* #fvis #ident #colon_token #ty });
                    }
                } else {
                    all_fields.push(quote! { #(#attrs)* #fvis #ident #colon_token #ty });
                }
            }
            all_fields.push(quote! { base_dir: std::path::PathBuf });
            quote! { { #(#all_fields),* } }
        }
        syn::Fields::Unnamed(fields_unnamed) => {
            let iter = fields_unnamed.unnamed.iter().map(|f| {
                let attrs = f.attrs.iter().filter(|attr| !attr.path().is_ident("queue"));
                let fvis = &f.vis;
                let ty = &f.ty;
                quote! { #(#attrs)* #fvis #ty }
            });
            quote! { ( #(#iter),*, std::path::PathBuf ); }
        }
        syn::Fields::Unit => quote! { {base_dir: std::path::PathBuf}},
    };

    // `{ #x, timestamp }` leaves a stray comma when the spine has no queues.
    let producer_fields = producer_fields.iter();
    let producer_init = producer_init.iter();

    let reconstructed_input_struct = quote! {
        #(#input_attrs)*
        #vis struct #struct_ident #generics_decl
        #reconstructed_fields
    };

    // ─── 3. compose generated code ────────────────────────────────────────
    let expanded = quote! {
        #reconstructed_input_struct // Use the reconstructed struct instead of #input

        #[derive(Clone, Debug, ::serde::Deserialize)]
        #[serde(default)]
        #vis struct #config_ident {
            #(#config_fields),*
        }
        impl Default for #config_ident {
            fn default() -> Self {
                Self { #(#config_defaults),* }
            }
        }

        // generated Consumers / Producers structs
        #[derive(Clone, Debug)]
        #vis struct #consumers_ident { #consumer_fields }
        impl #consumers_ident {
            pub fn attach<Tl: ::flux::tile::Tile<#struct_ident>>(tile: &Tl, spine: &mut #struct_ident) -> Self {
                Self { #consumer_init }
            }
        }

        #[derive(Clone, Copy, Debug)]
        #vis struct #producers_ident { #(#producer_fields,)* timestamp: ::flux::timing::TrackingTimestamp }
        impl #producers_ident {
            pub fn attach<Tl: ::flux::tile::Tile<#struct_ident>>(tile: &Tl, spine:&mut #struct_ident)->Self {
                let id = spine.tile_info.register_tile(tile.name());
                Self { #(#producer_init,)* timestamp: ::flux::timing::TrackingTimestamp::new(id) }
            }
        }

        impl ::flux::spine::SpineProducers for #producers_ident {
            #[inline]
            fn timestamp(&self) -> &::flux::timing::TrackingTimestamp { &self.timestamp }
            #[inline]
            fn timestamp_mut(&mut self) -> &mut ::flux::timing::TrackingTimestamp { &mut self.timestamp }
        }

        // AsRef / AsMut passthroughs + legacy impls
        #(#as_ref_impls)*
        #(#as_mut_impls)*
        #(#spine_as_ref_impls)*

        #gather_impl

        impl ::flux::spine::FluxSpine for #struct_ident {
            type Consumers = #consumers_ident;
            type Producers = #producers_ident;

            fn attach_consumers<Tl: ::flux::tile::Tile<Self>>(&mut self, tile: &Tl) -> Self::Consumers {
                #consumers_ident::attach(tile, self)
            }

            fn attach_producers<Tl: ::flux::tile::Tile<Self>>(&mut self, tile: &Tl) -> Self::Producers {
                #producers_ident::attach(tile, self)
            }

            fn register_tile(&mut self, name: ::flux::tile::TileName) -> u16 {
                self.tile_info.register_tile(name)
            }

            fn new_in_base_dir(base_dir: impl AsRef<std::path::Path>) -> Self {
                Self::new_with_base_dir(base_dir, None)
            }

            fn app_name() -> &'static str {
                #app_name_tokens
            }

            fn base_dir(&self) -> &std::path::Path {
                &self.base_dir
            }
        }

        impl #struct_ident {
            #generated_new_method_token_stream // Use the correctly generated new method

            #[::flux::tracing::instrument(skip_all, fields(system = "Spine"))]
            pub fn start<F>(mut self, on_panic: Option<Box<dyn Fn(&::std::panic::PanicHookInfo<'_>) + Sync + Send>>, custom_signal_handler: Option<::std::time::Duration>, f: F)
            where F: FnOnce(&mut ::flux::spine::ScopedSpine<'_, '_, #struct_ident>),
            {
                std::thread::scope(|s| {
                    let mut scoped = ::flux::spine::ScopedSpine::new(&mut self, s, on_panic, custom_signal_handler);
                    f(&mut scoped);
                    ::flux::core_affinity::set_for_current(*::flux::core_affinity::get_core_ids().unwrap().last().unwrap());
                });
                ::flux::tracing::info!("Finished…");
            }

            #[::flux::tracing::instrument(skip_all, fields(system = "Spine"))]
            pub fn start_no_persist<F>(self, on_panic: Option<Box<dyn Fn(&::std::panic::PanicHookInfo<'_>) + Sync + Send>>, custom_signal_handler: Option<::std::time::Duration>, f: F)
            where
                F: FnOnce(&mut ::flux::spine::ScopedSpine<'_, '_, #struct_ident>),
            {
                self.start(on_panic, custom_signal_handler, f);
            }

            pub fn message_names(&self) -> Vec<String>
            {
                vec![ #(#message_types),* ]

            }
       }

        unsafe extern "C" {
            #(#ffi_check_items)*
        }
    };

    TokenStream::from(expanded)
}
