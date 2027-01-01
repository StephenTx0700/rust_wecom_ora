use crate::config::AppConfig;
use crate::error::{BridgeError, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Component, Path};
use toml_edit::{Array, DocumentMut, Item, Table, Value};

/// Only file-policy fields may be edited through this endpoint. A missing override
/// inherits the global policy; an explicitly empty one grants no extra roots.
#[derive(Debug, Deserialize)]
#[serde(tag = "scope", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum FilePolicyEdit {
    Global { local_roots: Vec<String>, remote_roots: Vec<String> },
    Account { account: String, inherit: bool, roots: Vec<String> },
    Host { host: String, inherit: bool, roots: Vec<String> },
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub(crate) struct FilePolicySnapshot {
    pub local_roots: Vec<String>,
    pub remote_roots: Vec<String>,
    pub account_dirs: BTreeMap<String, Vec<String>>,
    pub host_dirs: BTreeMap<String, Vec<String>>,
    pub max_file_upload_bytes: u64,
}

impl FilePolicySnapshot {
    pub(crate) fn from_config(cfg: &AppConfig) -> Self {
        Self {
            local_roots: cfg.media.outgoing_allowed_dirs.clone(),
            remote_roots: cfg.media.remote_outgoing_allowed_dirs.clone(),
            account_dirs: cfg.dispatch.account_dirs.iter().map(|(k,v)|(k.clone(),v.clone())).collect(),
            host_dirs: cfg.dispatch.host_dirs.iter().map(|(k,v)|(k.clone(),v.clone())).collect(),
            max_file_upload_bytes: if cfg.media.max_file_upload_bytes == 0 {
                crate::orca::DEFAULT_OUTGOING_FILE_MAX_BYTES
            } else { cfg.media.max_file_upload_bytes },
        }
    }
}

pub(crate) fn configured_account_ids(cfg: &AppConfig) -> Vec<String> {
    if cfg.wecom_accounts.is_empty() { vec!["default".to_string()] }
    else { cfg.wecom_accounts.iter().map(|a|a.id.trim().to_string()).collect() }
}

fn invalid(message: &str) -> BridgeError { BridgeError::Config(message.to_string()) }

fn normalized_roots(values: &[String], remote: bool) -> Result<Vec<String>> {
    if values.len() > 128 { return Err(invalid("每个目录列表最多 128 项")); }
    let mut out = Vec::new();
    for raw in values {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.len() > 4096 || trimmed.chars().any(char::is_control) {
            return Err(invalid("目录不能为空、过长或包含控制字符；空列表表示不额外授权"));
        }
        let root = if remote {
            let p = trimmed.trim_end_matches('/');
            if p.is_empty() || !p.starts_with('/') ||
                p.split('/').any(|part| matches!(part, "." | "..")) ||
                crate::media::validate_remote_file_path(&format!("{p}/bridge-policy-probe.txt")).is_err() {
                return Err(invalid("远程白名单必须是安全的 POSIX 绝对子目录，不能为根目录、含路径穿越或敏感目录"));
            }
            p.to_string()
        } else {
            let p = Path::new(trimmed);
            if !p.is_absolute() || p.components().any(|c| matches!(c, Component::ParentDir)) {
                return Err(invalid("本地白名单必须是绝对目录，不允许 .. 穿越段"));
            }
            #[cfg(windows)]
            if !matches!(p.components().next(), Some(Component::Prefix(prefix))
                if matches!(prefix.kind(), std::path::Prefix::Disk(_) | std::path::Prefix::VerbatimDisk(_) |
                    std::path::Prefix::UNC(_,_) | std::path::Prefix::VerbatimUNC(_,_))) {
                return Err(invalid("本地白名单不支持 Windows 设备命名空间"));
            }
            #[cfg(windows)]
            if p.components().any(|c| matches!(c,Component::Normal(n) if n.to_str().map_or(true,|s| s.contains(':')))) {
                return Err(invalid("不允许 Windows 文件备用数据流路径"));
            }
            // Availability may change (mounted workspace). This is syntax validation;
            // each actual FILE is still canonicalized, checked against sensitive roots and sized.
            trimmed.to_string()
        };
        if !out.contains(&root) {out.push(root);}
    }
    Ok(out)
}

fn array_item(roots: Vec<String>) -> Item {
    let mut array=Array::new();
    for root in roots {array.push(root);}
    Item::Value(Value::Array(array))
}

fn edit_map(doc:&mut DocumentMut, table:&str, key:&str, values:Option<Vec<String>>) -> Result<()> {
    // Removing an absent override is a no-op. Keep adjacent dispatch settings intact.
    if doc.get("dispatch").is_none() {
        if values.is_none() {return Ok(());}
        doc.insert("dispatch",Item::Table(Table::new()));
    }
    let inline=doc["dispatch"].as_inline_table().is_some();
    let dispatch=doc["dispatch"].as_table_like_mut().ok_or_else(||invalid("dispatch 必须是表"))?;
    if dispatch.get(table).is_none() {
        if values.is_none() {return Ok(());}
        let new_map=if inline {Item::Value(Value::InlineTable(toml_edit::InlineTable::new()))}
            else {Item::Table(Table::new())};
        dispatch.insert(table,new_map);
    }
    let map=dispatch.get_mut(table).and_then(Item::as_table_like_mut)
        .ok_or_else(||invalid("目录覆盖配置必须是表"))?;
    match values {
        Some(roots)=>{map.insert(key,array_item(roots));}
        None=>{map.remove(key);}
    }
    Ok(())
}

pub(crate) fn apply_file_policy_edit(input:&str, edit:&FilePolicyEdit) -> Result<String> {
    // Parse strongly typed config without rendering its contents in an error (may contain credentials).
    let cfg: AppConfig=toml::from_str(input).map_err(|_|invalid("原配置无法解析，未保存文件权限"))?;
    let mut doc:DocumentMut=input.parse().map_err(|_|invalid("原配置无法编辑，未保存文件权限"))?;
    match edit {
        FilePolicyEdit::Global{local_roots,remote_roots} => {
            let local=normalized_roots(local_roots,false)?;
            let remote=normalized_roots(remote_roots,true)?;
            let media=doc.get_mut("media").and_then(Item::as_table_like_mut).ok_or_else(||invalid("media 配置必须是表"))?;
            media.insert("outgoing_allowed_dirs",array_item(local));
            media.insert("remote_outgoing_allowed_dirs",array_item(remote));
        }
        FilePolicyEdit::Account{account,inherit,roots} => {
            if !configured_account_ids(&cfg).iter().any(|id|id==account) {
                return Err(invalid("未找到配置中的账号，不写入文件权限"));
            }
            if *inherit && !roots.is_empty() {return Err(invalid("继承模式不能同时提交独立目录"));}
            let roots=if *inherit {None} else {Some(normalized_roots(roots,false)?)};
            edit_map(&mut doc,"account_dirs",account,roots)?;
        }
        FilePolicyEdit::Host{host,inherit,roots} => {
            if host.trim()!=host || !crate::orca::is_valid_remote_host(host) {
                return Err(invalid("远程主机标识无效；请与 Orca 目标 @ 后的标识完全一致"));
            }
            if *inherit && !roots.is_empty() {return Err(invalid("继承模式不能同时提交独立目录"));}
            let roots=if *inherit {None} else {Some(normalized_roots(roots,true)?)};
            edit_map(&mut doc,"host_dirs",host,roots)?;
        }
    }
    let output=doc.to_string();
    let _:AppConfig=toml::from_str(&output).map_err(|_|invalid("生成的配置无效，未保存文件权限"))?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    const BASE:&str=include_str!("../config.example.toml");

    #[test]
    fn explicit_empty_inheritance_and_unrelated_settings_are_preserved() {
        let here=std::env::current_dir().unwrap();
        let base_cfg:AppConfig=toml::from_str(BASE).unwrap();
        let account=configured_account_ids(&base_cfg)[0].clone();
        let a=here.join("output-a").display().to_string();
        let b=here.join("output-b").display().to_string();
        let input=apply_file_policy_edit(BASE,&FilePolicyEdit::Global{local_roots:vec![a.clone(),a.clone()],remote_roots:vec!["/srv/reports/".into()]}).unwrap();
        let input=apply_file_policy_edit(&input,&FilePolicyEdit::Account{account:account.clone(),inherit:false,roots:vec![]}).unwrap();
        let input=apply_file_policy_edit(&input,&FilePolicyEdit::Host{host:"work-host".into(),inherit:false,roots:vec![]}).unwrap();
        let cfg:AppConfig=toml::from_str(&input).unwrap();
        assert_eq!(cfg.media.outgoing_allowed_dirs,vec![a.clone()]);
        assert_eq!(cfg.media.remote_outgoing_allowed_dirs,vec!["/srv/reports"]);
        assert_eq!(cfg.dispatch.account_dirs.get(&account),Some(&Vec::new()));
        assert_eq!(cfg.dispatch.host_dirs.get("work-host"),Some(&Vec::new()));
        let input=apply_file_policy_edit(&input,&FilePolicyEdit::Account{account:account.clone(),inherit:false,roots:vec![b.clone()]}).unwrap();
        let input=apply_file_policy_edit(&input,&FilePolicyEdit::Host{host:"work-host".into(),inherit:true,roots:vec![]}).unwrap();
        let cfg:AppConfig=toml::from_str(&input).unwrap();
        assert_eq!(cfg.dispatch.account_dirs.get(&account),Some(&vec![b]));
        assert!(!cfg.dispatch.host_dirs.contains_key("work-host"));
        let input=apply_file_policy_edit(&input,&FilePolicyEdit::Account{account:account.clone(),inherit:true,roots:vec![]}).unwrap();
        let cfg:AppConfig=toml::from_str(&input).unwrap();
        assert!(!cfg.dispatch.account_dirs.contains_key(&account));
        assert_eq!(cfg.media.outgoing_allowed_dirs,vec![a]);
        let before:AppConfig=toml::from_str(BASE).unwrap();
        assert_eq!(before.dispatch.global_limit,cfg.dispatch.global_limit);
        assert_eq!(before.orca.cli_bin,cfg.orca.cli_bin);
        assert_eq!(before.wecom_ws.bot_id,cfg.wecom_ws.bot_id);
    }

    #[test]
    fn edits_preserve_existing_overrides_and_inline_table_shape() {
        let mut doc:DocumentMut=BASE.parse().unwrap();
        // Preserve an unrelated host override and adjacent limit; support inline maps too.
        let mut dispatch=toml_edit::InlineTable::new();
        dispatch.insert("global_limit",Value::from(8));
        let mut hosts=toml_edit::InlineTable::new();
        let mut paths=Array::new(); paths.push("/srv/existing");
        hosts.insert("existing-host",Value::Array(paths));
        dispatch.insert("host_dirs",Value::InlineTable(hosts));
        doc["dispatch"]=Item::Value(Value::InlineTable(dispatch));
        let account=configured_account_ids(&toml::from_str::<AppConfig>(BASE).unwrap())[0].clone();
        let input=apply_file_policy_edit(&doc.to_string(),&FilePolicyEdit::Account{account:account.clone(),inherit:false,roots:vec![]}).unwrap();
        let input=apply_file_policy_edit(&input,&FilePolicyEdit::Host{host:"new-host".into(),inherit:false,roots:vec!["/srv/new".into()]}).unwrap();
        let cfg:AppConfig=toml::from_str(&input).unwrap();
        assert_eq!(cfg.dispatch.global_limit,8);
        assert_eq!(cfg.dispatch.account_dirs.get(&account),Some(&Vec::new()));
        assert_eq!(cfg.dispatch.host_dirs.get("existing-host"),Some(&vec!["/srv/existing".into()]));
        assert_eq!(cfg.dispatch.host_dirs.get("new-host"),Some(&vec!["/srv/new".into()]));
    }

    #[test]
    fn validation_rejects_unrestricted_unknown_account_traversal_and_remote_root() {
        assert!(serde_json::from_str::<FilePolicyEdit>(r#"{"scope":"unrestricted"}"#).is_err());
        assert!(serde_json::from_str::<FilePolicyEdit>(r#"{"scope":"account","account":"main"}"#).is_err());
        assert!(serde_json::from_str::<FilePolicyEdit>(r#"{"scope":"host","host":"work-host","inherit":true}"#).is_err());
        assert!(serde_json::from_str::<FilePolicyEdit>(r#"{"scope":"global","local_roots":[],"remote_roots":[],"allow_all":true}"#).is_err());
        assert!(apply_file_policy_edit(BASE,&FilePolicyEdit::Account{account:"unknown".into(),inherit:false,roots:vec![]}).is_err());
        assert!(normalized_roots(&["relative".into()],false).is_err());
        assert!(normalized_roots(&["/srv/../etc".into()],true).is_err());
        assert!(normalized_roots(&["/".into()],true).is_err());
        assert!(normalized_roots(&["/home/u/.ssh".into()],true).is_err());
        assert!(apply_file_policy_edit(BASE,&FilePolicyEdit::Host{host:"-invalid".into(),inherit:false,roots:vec![]}).is_err());
    }
}
