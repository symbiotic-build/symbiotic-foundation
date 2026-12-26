use super::{HarnessError, Result, WorkerMcpServer, validate};
use serde_json::{Value, json};
use std::{collections::VecDeque, fs::File, io::Write, os::unix::fs::FileExt, sync::Arc};

pub(super) const PAGE_BYTES: u64 = 8000;
const KEEP: usize = 16;

#[derive(Default)]
pub(super) struct Answers {
    next_id: u64,
    history: VecDeque<(String, Arc<File>)>,
}

impl WorkerMcpServer {
    pub(super) async fn save_answer(&self, text: String) -> Result<String> {
        if text.len() as u64 <= PAGE_BYTES {
            return Ok(text);
        }
        let mut file = tempfile::tempfile()?;
        file.write_all(text.as_bytes())?;
        let mut answers = self.answers.lock().await;
        answers.next_id += 1;
        let id = format!("a{}", answers.next_id);
        let reply = answer(&id, &file, 1)?;
        if answers.history.len() == KEEP {
            answers.history.pop_front();
        }
        answers.history.push_back((id, Arc::new(file)));
        Ok(reply)
    }

    pub(super) async fn read_answer(&self, args: &Value) -> Result<String> {
        validate(args, &["answer_id", "page"])?;
        let id = args["answer_id"]
            .as_str()
            .ok_or_else(|| HarnessError::Workspace("answer_id required".into()))?;
        let page = Page::parse_number(&args["page"])?;
        let file = self
            .answers
            .lock()
            .await
            .history
            .iter()
            .find(|(key, _)| key == id)
            .map(|(_, file)| file.clone())
            .ok_or_else(|| {
                HarnessError::Workspace(format!(
                    "answer_unknown: only the last {KEEP} long answers are kept"
                ))
            })?;
        answer(id, &file, page)
    }
}

fn answer(id: &str, file: &File, page: u64) -> Result<String> {
    let header = format!("answer_id: {id}");
    let Page { pages, content, .. } = Page::read(file, Some(page), false, &header)?;
    let mut reply = format!("{header}\npage: {page} of {pages}\n");
    if page < pages {
        let next = json!({"answer_id":id,"page":page+1});
        reply.push_str(&format!("next: read_page {next}\n"));
    }
    reply.push_str("--- answer ---\n");
    reply.push_str(&content);
    Ok(reply)
}

// Each cut starts at most 8000 bytes after the previous one. Starting from
// a fixed multiple of 8000 could make the page after a split character too long.
fn page_end(file: &File, cut: u64, len: u64, running: bool) -> Result<u64> {
    let offset = cut.saturating_sub(3);
    let size = ((cut + 3).min(len) - offset) as usize;
    let mut bytes = [0; 6];
    file.read_exact_at(&mut bytes[..size], offset)?;
    let index = (cut - offset) as usize;
    for start in 0..index {
        let width = match bytes[start] {
            0xc2..=0xdf => 2,
            0xe0..=0xef => 3,
            0xf0..=0xf4 => 4,
            _ => continue,
        };
        let end = start + width;
        if end <= index {
            continue;
        }
        let character = std::str::from_utf8(&bytes[start..end.min(size)]);
        if character.is_ok() || (running && character.is_err_and(|err| err.error_len().is_none())) {
            return Ok(offset + start as u64);
        }
    }
    Ok(cut)
}

pub(super) struct Page {
    pub number: u64,
    pub pages: u64,
    pub pending: u64,
    pub invalid: usize,
    pub content: String,
}

impl Page {
    pub fn parse_number(value: &Value) -> Result<u64> {
        value
            .as_u64()
            .filter(|&n| n > 0)
            .ok_or_else(|| HarnessError::Workspace("page must be a positive integer".into()))
    }

    pub fn read(file: &File, page: Option<u64>, running: bool, header: &str) -> Result<Self> {
        let len = file.metadata()?.len();
        let mut pages = 0u64;
        let mut end = 0;
        let mut selected = None;
        let mut pending = 0;
        loop {
            let start = end;
            let cut = (start + PAGE_BYTES).min(len);
            end = page_end(file, cut, len, running)?;
            if cut == len && end < cut {
                pending = cut - end;
                if start == end && pages > 0 {
                    break;
                }
            }
            pages += 1;
            if page.is_none_or(|n| n == pages) {
                selected = Some((start, end));
            }
            if cut == len {
                break;
            }
        }
        let page = page.unwrap_or(pages);
        let (start, end) = selected.ok_or_else(|| {
            HarnessError::Workspace(format!("{header}\npage must be from 1 to {pages}"))
        })?;
        let mut content = vec![0; (end - start) as usize];
        file.read_exact_at(&mut content, start)?;
        let mut invalid = 0;
        let mut index = 0;
        while let Err(err) = std::str::from_utf8(&content[index..]) {
            index += err.valid_up_to();
            let count = err.error_len().unwrap_or(content.len() - index);
            content[index..index + count].fill(b'?');
            invalid += count;
            index += count;
        }
        Ok(Self {
            number: page,
            pages,
            pending,
            invalid,
            content: String::from_utf8(content).expect("invalid bytes replaced"),
        })
    }
}
