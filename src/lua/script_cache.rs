use std::{
    collections::{HashMap, VecDeque},
    rc::Rc,
};

use mlua::{Function, Lua};

use crate::error::Frame;

const MAX_SCRIPTS: usize = 256;
const MAX_SOURCE_BYTES: usize = 256 * 1024;

pub(super) struct ScriptCache<'lua> {
    lua: &'lua Lua,
    functions: HashMap<Rc<str>, Function<'lua>>,
    insertion_order: VecDeque<Rc<str>>,
    source_bytes: usize,
}

impl<'lua> ScriptCache<'lua> {
    pub(super) fn new(lua: &'lua Lua) -> Self {
        Self {
            lua,
            functions: HashMap::new(),
            insertion_order: VecDeque::new(),
            source_bytes: 0,
        }
    }

    pub(super) async fn eval(&mut self, source: &str) -> mlua::Result<Frame> {
        if source.len() > MAX_SOURCE_BYTES {
            return self.lua.load(source).eval_async().await;
        }
        if let Some(function) = self.functions.get(source) {
            return function.call_async(()).await;
        }

        // 显式访问 _ENV 的脚本可能改写函数的环境上值，需要保留每次独立加载的语义。
        if source.contains("_ENV") || source.as_bytes().starts_with(b"\x1bLua") {
            return self.lua.load(source).eval_async().await;
        }

        // 沿用 eval_async 对纯表达式和脚本语句块的支持。
        let function = self
            .lua
            .load(format!("return {source}"))
            .into_function()
            .or_else(|_| self.lua.load(source).into_function())?;

        while self.functions.len() >= MAX_SCRIPTS
            || self.source_bytes + source.len() > MAX_SOURCE_BYTES
        {
            let oldest = self.insertion_order.pop_front().unwrap();
            self.source_bytes -= oldest.len();
            self.functions.remove(&oldest);
        }

        let key: Rc<str> = Rc::from(source);
        self.source_bytes += key.len();
        self.insertion_order.push_back(Rc::clone(&key));
        self.functions
            .entry(key)
            .or_insert(function)
            .call_async(())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[tokio::test]
    async fn cached_expression_uses_current_keys_and_arguments() {
        let lua = Lua::new();
        let mut cache = ScriptCache::new(&lua);
        let expression = "KEYS[1] .. ARGV[1]";

        for (key, arg, expected) in [("first", "1", "first1"), ("second", "2", "second2")] {
            lua.globals()
                .set("KEYS", lua.create_sequence_from([key]).unwrap())
                .unwrap();
            lua.globals()
                .set("ARGV", lua.create_sequence_from([arg]).unwrap())
                .unwrap();
            assert_eq!(
                cache.eval(expression).await.unwrap(),
                Frame::Bulk(Bytes::from_static(expected.as_bytes()))
            );
        }

        assert_eq!(cache.functions.len(), 1);
        assert_eq!(cache.insertion_order.len(), 1);
        assert!(cache.functions.contains_key(expression));
    }

    #[tokio::test]
    async fn scripts_that_rebind_the_environment_start_fresh() {
        let lua = Lua::new();
        lua.globals().set("marker", 7).unwrap();
        let mut cache = ScriptCache::new(&lua);
        let script = "local previous = marker; _ENV = {marker = 99}; return previous";

        for _ in 0..2 {
            assert_eq!(cache.eval(script).await.unwrap(), Frame::Integer(7));
        }
        assert!(!cache.functions.contains_key(script));
    }

    #[tokio::test]
    async fn cache_evicts_old_entries_at_the_count_and_source_size_limits() {
        let lua = Lua::new();
        let mut cache = ScriptCache::new(&lua);
        for index in 0..=MAX_SCRIPTS {
            let source = format!("return {index}");
            assert_eq!(
                cache.eval(&source).await.unwrap(),
                Frame::Integer(index as i64)
            );
        }
        assert_eq!(cache.functions.len(), MAX_SCRIPTS);
        assert!(!cache.functions.contains_key("return 0"));

        let comment = "-".repeat(MAX_SOURCE_BYTES / 2);
        let older = format!("--{comment}\nreturn 7");
        let newer = format!("--{comment}\nreturn 8");
        assert_eq!(cache.eval(&older).await.unwrap(), Frame::Integer(7));
        assert_eq!(cache.eval(&newer).await.unwrap(), Frame::Integer(8));
        assert!(!cache.functions.contains_key(older.as_str()));
        assert!(cache.functions.contains_key(newer.as_str()));
        assert!(cache.source_bytes <= MAX_SOURCE_BYTES);

        let oversized = format!("--{comment}{comment}\nreturn 9");
        assert_eq!(cache.eval(&oversized).await.unwrap(), Frame::Integer(9));
        assert!(!cache.functions.contains_key(oversized.as_str()));
    }
}
