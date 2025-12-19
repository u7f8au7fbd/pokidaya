use futures::stream::{self, StreamExt};
use serde::Deserialize;
use std::fs;
use std::path::Path;

#[derive(Debug, Deserialize)]
struct SearchResult {
    rank: u32,
    #[allow(dead_code)]
    title: String,
    url: String,
}

#[derive(Debug, Deserialize)]
struct JsonData {
    query: String,
    #[allow(dead_code)]
    page: u32,
    #[allow(dead_code)]
    timestamp: String,
    #[allow(dead_code)]
    result_count: u32,
    results: Vec<SearchResult>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let base_path = "./data/SEO対策+研究"; // JSONファイルが存在するパス

    // 1. JSONファイルの存在チェック（1.json〜n.json）
    let mut existing_files: Vec<u32> = Vec::new();
    let mut n = 1u32;

    loop {
        let file_path = format!("{}/{}.json", base_path, n);
        if Path::new(&file_path).exists() {
            existing_files.push(n);
            n += 1;
        } else {
            // 次のファイルも確認（欠番チェック用、最大100まで探索）
            let mut found_more = false;
            for check in (n + 1)..=(n + 100) {
                let check_path = format!("{}/{}.json", base_path, check);
                if Path::new(&check_path).exists() {
                    println!("警告: 欠番検出 - {}.json が存在しない（{}.json は存在）", n, check);
                    n = check;
                    found_more = true;
                    break;
                }
            }
            if !found_more {
                break;
            }
        }
    }

    if existing_files.is_empty() {
        eprintln!("エラー: JSONファイルが見つからない");
        return Ok(());
    }

    println!("検出ファイル: {:?}", existing_files);

    // 2. 全URLを通し番号付きで収集
    let mut urls: Vec<(u32, String)> = Vec::new();
    let mut global_rank = 0u32;
    let mut query_name = String::new();

    for file_num in &existing_files {
        let file_path = format!("{}/{}.json", base_path, file_num);
        let content = fs::read_to_string(&file_path)?;
        let data: JsonData = serde_json::from_str(&content)?;

        if query_name.is_empty() {
            query_name = data.query.clone();
        }

        for result in data.results {
            global_rank += 1;
            urls.push((global_rank, result.url));
        }
    }

    println!("総URL数: {}", urls.len());
    println!("クエリ名: {}", query_name);

    // 3. 出力ディレクトリ作成
    let sanitized_query = sanitize_for_path(&query_name);
    let output_dir = format!("./html/{}", sanitized_query);
    fs::create_dir_all(&output_dir)?;
    println!("出力先: {}", output_dir);

    // 4. HTTPクライアント作成
    let client = reqwest::Client::builder()
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")
        .timeout(std::time::Duration::from_secs(15))
        .build()?;

    // 5. 10チャンクに分割して並列アクセス
    let chunk_count = 10;
    let chunk_size = (urls.len() + chunk_count - 1) / chunk_count;

    for (chunk_idx, chunk) in urls.chunks(chunk_size).enumerate() {
        println!("\n--- チャンク {}/{} 処理中 ({} URLs) ---", chunk_idx + 1, chunk_count.min((urls.len() + chunk_size - 1) / chunk_size), chunk.len());

        let results: Vec<_> = stream::iter(chunk.iter().cloned())
            .map(|(rank, url)| {
                let client = client.clone();
                let output_dir = output_dir.clone();

                async move {
                    fetch_and_save(&client, rank, &url, &output_dir).await
                }
            })
            .buffer_unordered(5) // 同時接続数制限
            .collect()
            .await;

        // 結果サマリ
        let success_count = results.iter().filter(|r| r.is_ok()).count();
        let fail_count = results.iter().filter(|r| r.is_err()).count();
        println!("チャンク{}: 成功={}, 失敗={}", chunk_idx + 1, success_count, fail_count);

        // チャンク間で少し待機（サーバー負荷軽減）
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }

    println!("\n完了");
    Ok(())
}

async fn fetch_and_save(
    client: &reqwest::Client,
    rank: u32,
    url: &str,
    output_dir: &str,
) -> Result<(), String> {
    let sanitized_url = sanitize_for_filename(url);
    
    match client.get(url).send().await {
        Ok(response) => {
            if response.status().is_success() {
                match response.text().await {
                    Ok(html) => {
                        // 成功: ✅[n] url.html
                        let filename = format!("✅[{}] {}.html", rank, sanitized_url);
                        let filepath = format!("{}/{}", output_dir, filename);

                        match fs::write(&filepath, &html) {
                            Ok(_) => {
                                println!("✅[{}] 成功: {}", rank, truncate_str(url, 60));
                                Ok(())
                            }
                            Err(e) => {
                                let msg = format!("❌[{}] 書込失敗: {}", rank, e);
                                eprintln!("{}", msg);
                                Err(msg)
                            }
                        }
                    }
                    Err(e) => {
                        // 本文取得失敗: ❌[n] url.html
                        let filename = format!("❌[{}] {}.html", rank, sanitized_url);
                        let filepath = format!("{}/{}", output_dir, filename);
                        let error_content = format!("<!-- ERROR: 本文取得失敗 -->\n<!-- {} -->\n<!-- URL: {} -->", e, url);
                        let _ = fs::write(&filepath, &error_content);
                        
                        let msg = format!("❌[{}] 本文取得失敗: {}", rank, e);
                        eprintln!("{}", msg);
                        Err(msg)
                    }
                }
            } else {
                // HTTPエラー: ❌[n] url.html
                let filename = format!("❌[{}] {}.html", rank, sanitized_url);
                let filepath = format!("{}/{}", output_dir, filename);
                let error_content = format!("<!-- ERROR: HTTP {} -->\n<!-- URL: {} -->", response.status(), url);
                let _ = fs::write(&filepath, &error_content);
                
                let msg = format!("❌[{}] HTTPエラー {}: {}", rank, response.status(), truncate_str(url, 40));
                eprintln!("{}", msg);
                Err(msg)
            }
        }
        Err(e) => {
            // 接続失敗/タイムアウト: ❌[n] url.html
            let filename = format!("❌[{}] {}.html", rank, sanitized_url);
            let filepath = format!("{}/{}", output_dir, filename);
            let error_content = format!("<!-- ERROR: 接続失敗 -->\n<!-- {} -->\n<!-- URL: {} -->", e, url);
            let _ = fs::write(&filepath, &error_content);
            
            let msg = format!("❌[{}] 接続失敗: {} - {}", rank, truncate_str(url, 40), e);
            eprintln!("{}", msg);
            Err(msg)
        }
    }
}

/// パス用サニタイズ（ディレクトリ名）
fn sanitize_for_path(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else if c == ' ' {
                '_'
            } else {
                '_'
            }
        })
        .collect()
}

/// ファイル名用サニタイズ（URL→ファイル名）
fn sanitize_for_filename(url: &str) -> String {
    // https://, http://, www. を削除
    let cleaned = url
        .trim_start_matches("https://")
        .trim_start_matches("http://")
        .trim_start_matches("www.");

    let sanitized: String = cleaned
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();

    // ファイル名長制限（WindowsのMAX_PATH対策）
    if sanitized.len() > 150 {
        sanitized[..150].to_string()
    } else {
        sanitized
    }
}

/// 文字列を指定長で切り詰め
fn truncate_str(s: &str, max_len: usize) -> String {
    if s.len() > max_len {
        format!("{}...", &s[..max_len])
    } else {
        s.to_string()
    }
}