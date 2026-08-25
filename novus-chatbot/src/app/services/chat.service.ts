import { Injectable } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { Observable } from 'rxjs';
import { fetchEventSource, EventStreamContentType } from '@microsoft/fetch-event-source';
import { environment } from '../../environments/environment';
import { AuthService } from './auth.service';

@Injectable({
  providedIn: 'root'
})
export class ChatService {

  baseUrl: string = environment.baseUrl;  // Main API Gateway base URL
  netqueryUrl: string = environment.streamqueryApiUrl;
  historyUrl: string = environment.historyApiUrl;

  constructor(
    private http: HttpClient,
    private authService: AuthService
  ) { }

  async getSuggestions() {
    const url = `${this.baseUrl}/suggestions`;
    return await this.http.get(url)
  }

  async getThreads() {
    const url = `${this.baseUrl}/threads`;
    return await this.http.get(url)
  }

  async saveThread(userInput: string, metadata?: any) {
    const payload = {
      "title": userInput,
      "metadata": metadata || {}
    }
    const url = `${this.baseUrl}/threads`;
    return await this.http.post(url, payload)
  }

  async updateThreadName(threadId: string, threadName: string) {
    const payload = {
      "name": threadName
    }
    const url = `${this.baseUrl}/threads/${threadId}`;
    return await this.http.put(url, payload)
  }

  async deleteThread(threadId: string) {
    const url = `${this.baseUrl}/threads/${threadId}`;
    return await this.http.delete(url)
  }

  async getChatByThreadId(threadId: string) {
    const url = `${this.baseUrl}/threads/${threadId}/messages`;
    return await this.http.get(url)
  }

  async saveChat(threadId: string, message: string) {
    const payload = {
      "thread_id": threadId,
      "message": message
    }
    const url = `${this.baseUrl}/threads/${threadId}/messages`;
    return await this.http.post(url, payload)
  }

  async saveChatFeedback(threadId: string, messageId: string, message: string) {
    const payload = {
      "vote": true,
      "comment": "This is what i expected",
      "reason": "CORRECT"
    }
    const url = `${this.baseUrl}/threads/${threadId}/messages/${messageId}/feedback`;
    return await this.http.post(url, payload)
  }

  getHistory(): Observable<any> {
    const url = this.historyUrl;
    const headers = {
      'Content-Type': 'application/json'
    };
    return this.http.get(url, { headers: headers });
  }

  /**
   * Send a question to the RAG pipeline.
   *
   * conversationId is the thread id. It lets the backend resolve follow-up questions
   * ("explain the second stage") against the earlier turns of this thread before it
   * retrieves; without it every message is treated as an unrelated new question.
   */
  sendMessageToNetquery(message: string, conversationId?: string): Observable<any> {
    const url = this.netqueryUrl;
    const payload: { [key: string]: any } = {
    // "query": "show process-level inbound error-handling stats in BGP on 8000 router",
    "tenant_id": "NOVUS_RAG",
    //   "filters": { "topic": "Device", "device": "Router", "version": "8000" },
    "query": message,
    "debug": true,
    "top_k": 3,
    "synthesize": true
}
    if (conversationId) {
      payload['conversation_id'] = conversationId;
    }
    const token = sessionStorage.getItem(environment.authTokenKey);
    const headers: { [key: string]: string } = {
      'Content-Type': 'application/json'
    };
    if (token) {
      headers['Authorization'] = `Bearer ${token}`;
    }

    // Mock: if message is 'mockfile', emit a single message with both text and file info
    if (message === 'mockfile') {
      return new Observable(observer => {
        observer.next(JSON.stringify({
          type: 'file',
          filename: 'sample_report.txt',
          content: 'U2FtcGxlIGZpbGUgY29udGVudCBmb3IgZG93bmxvYWQgdGVzdGluZy4=',
          filetype: 'text/plain',
          result: 'Here is your requested report. Please download the file below.'
        }));
        observer.complete();
      });
    }
    return new Observable(observer => {
      const ctrl = new AbortController();
      let retries = 1;
      let streamStarted = false;

      fetchEventSource(url, {
        method: 'POST',
        headers: headers,
        body: JSON.stringify(payload),
        signal: ctrl.signal,
        onopen: async (response) => {
          if (response.status === 401 || response.status === 403) {
            // Manually trigger logout for auth errors
            this.authService.logout(true);
            observer.error(new Error(`Authorization failed with status ${response.status}`));
            ctrl.abort(); // Stop the request
            return;
          }
          if (response.ok && response.headers.get('content-type')?.includes(EventStreamContentType)) {
            return; // Everything is just fine
          }
          throw new Error(`Failed to connect. Status: ${response.status}, Content-Type: '${response.headers.get('content-type')}'`);
        },
        onmessage: (ev) => {
          streamStarted = true;
          if (ev.event === 'close') {
            observer.complete();
          } else {
            observer.next(ev.data);
          }
        },
        onclose: () => {
          // The connection was closed by the server.
          observer.complete();
        },
        onerror: (err) => {
          // Only retry a failure to establish the connection. Once the stream has
          // started, a retry re-runs the whole RAG query -- doubling load on exactly
          // the slow queries that are already struggling -- so fail loudly instead.
          if (retries > 0 && !streamStarted) {
            retries--;
            console.warn('Query stream failed before any data; retrying once.', err);
            return 1000; // Retry after 1 second
          }
          observer.error(err);
          throw err; // This will stop the fetchEventSource from retrying.
        }
      });

      // When the subscriber unsubscribes, abort the fetch request.
      return () => ctrl.abort();
    });
  }


    // const url = 'http://10.127.195.150:8001/api/v1/netquery/query/';
    // const payload = {
    //   "query_message": message
    // };
    // const headers = {
    //   'Authorization': 'Token 5fa9ad37942852981187a1ae28ecc86cfaa034b4',
    //   'Content-Type': 'application/json'
    // };
    // return await firstValueFrom(this.http.post(url, payload, { headers: headers }));
}
