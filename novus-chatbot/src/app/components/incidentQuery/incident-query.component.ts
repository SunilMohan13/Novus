import { Component, computed, inject, ViewChild, ElementRef, ChangeDetectorRef, AfterViewChecked, OnDestroy, NgZone } from '@angular/core';
import { FormControl, FormGroup, Validators } from '@angular/forms';
import { DomSanitizer, SafeHtml } from '@angular/platform-browser';
import { ModalTemplateComponent } from '../modal/modal.component';
import { ChatService } from '../../services/chat.service';
import { ThemeService } from '../../services/theme.service';
import { Observable } from 'rxjs';
import { marked } from 'marked';

@Component({
  selector: 'incident-query',
  templateUrl: './incident-query.component.html',
  styleUrl: './incident-query.component.css',
    standalone: false
})
export class incidentQueryComponent implements AfterViewChecked, OnDestroy {
  public username: string | null = sessionStorage.getItem('username')?.split('@')[0] || "Test";
  activeTab: string = 'chat';
  activeDataView: 'dashboard' | 'import' | 'status' = 'dashboard';

  selectTab(tab: string) {
    this.activeTab = tab;
  }

  selectDataView(view: 'dashboard' | 'import' | 'status') {
    this.activeDataView = view;
  }

  showDocuments() {
    this.activeTab = 'documents';
  }

  showDataDashboard() {
    this.activeTab = 'data';
  }

  isDarkMode$: Observable<boolean>;
  private shouldAutoScroll = true;
  private messagesLength = 0;

  @ViewChild('chatContainer') private chatContainer!: ElementRef;
  activeIndex: any = {};
  threads: any[] = [];
  groupedThreads: { [key: string]: any[] } = {};
  isNewThread: boolean = false;
  selectedThread: any = {};
  textareaValue = '';
  maxCharsPerLineInThreadInput = 50;
  baseHeight = 50.5;
  maxHeight = 200;
  isFocused = false;
  messages: any[] = [];
  threadMessages: { [key: string]: any[] } = {};
  newThreadCreated: boolean = false;
  loadingSend: boolean = false;
  actionConfigs: { [threadId: string]: any } = {};
  config = computed((): any => ({}));
  shellConfig = computed((): any => ({}));
  headerConfig = computed((): any => ({ heading: 'My AI Assistant' }));

  positiveOptions: any = ['Correct', 'Helpful', 'Other'];
  negativeOptions: any = ['Incorrect', 'Not helpful', 'Unsafe', 'Other'];
  feedbackMessageId: string = "";
  feedbackType: string = "";

  feedbackForm = new FormGroup({
    comment: new FormControl(''),
    reason: new FormControl([], [Validators.required]),
  });

  // Properties to track new messages
  private previousMessagesLength = 0;
  private newMessageTimestamp = 0;

  constructor(
    private cdRef: ChangeDetectorRef,
    private sanitizer: DomSanitizer,
    private chatService: ChatService,
    private themeService: ThemeService,
    private zone: NgZone
  ) {
    this.isDarkMode$ = this.themeService.isDarkMode$;
  }

  ngOnInit() {
    this.isNewThread = false;
    this.messages = [];
    this.messagesLength = this.messages.length;

    this.loadChatHistory();

    let textarea = document.querySelector('textarea') as HTMLTextAreaElement;
    if (textarea) {
      textarea.style.height = this.baseHeight + 'px';
    }
  }

  loadChatHistory() {
    const mockResponse = {
      "items": [
        {
          "id": "1",
          "query_message": "show ip interface brief",
          "response_message": "Interface IP-Address OK? Method Status Protocol Vlan",
          "received_timestamp": "2025-09-09T12:35:45.123Z",
          "completion_timestamp": "2025-09-09T12:35:48.456Z",
          "agent_type": "CLI Agent"
        },
        {
          "id": "2",
          "query_message": "what is the status of bgp?",
          "response_message": "BGP is running",
          "received_timestamp": "2025-09-08T10:20:30.789Z",
          "completion_timestamp": "2025-09-08T10:20:33.987Z",
          "agent_type": "BGP Agent"
        },
        {
          "id": "3",
          "query_message": "show version",
          "response_message": "Network OS Software, Version 17.03.01a",
          "received_timestamp": "2025-08-10T15:00:00.000Z",
          "completion_timestamp": "2025-08-10T15:00:02.000Z",
          "agent_type": "System Agent"
        }
      ]
    };

    // this.processHistoryResponse(mockResponse);
    this.chatService.getHistory().subscribe({
      next: (response: any) => {
        if (response && Array.isArray(response.history)) {
          this.processHistoryResponse(response);
        } else {
          // Handle empty or error response
          this.threads = [];
          this.threadMessages = {};
          console.error('No history found or API error:', response?.detail || response);
        }
      },
      error: (err) => {
        console.error('API failed error', err);
        this.threads = [];
        this.threadMessages = {};
      }
    });
  }

  processHistoryResponse(response: any) {
      const today = new Date();
      const todayMessages: any[] = [];
      const todayThreadId = 'today_thread';
      const threadsByDate: { [key: string]: any } = {};

      this.threadMessages = {};

      response.history.forEach((item: any) => {
        const itemDate = new Date(item.timestamp);
        const queryMessage = {
          _id: 'msg_' + item.query_id + '_q',
          createdAt:  item.timestamp,
          message: {
            metadata: { sender: 'USER' },
            output: item.query_text,
            safeOutput: this.createSafeHtml(item.response_data.query)
          }
        };
        const responseMessage = this.createResponseMessage(item);

        if (this.isSameDay(itemDate, today)) {
          todayMessages.push(queryMessage, responseMessage);
        } else {
          const dateString = itemDate.toISOString().split('T')[0];
          if (!threadsByDate[dateString]) {
            threadsByDate[dateString] = {
              _id: 'thread_' + dateString,
              name: item.response_data.synthesis,
              usecase_name:  "System Agent",
              createdAt: item.timestamp,
              messages: []
            };
          }
          threadsByDate[dateString].messages.push(queryMessage, responseMessage);
        }
      });

      this.threads = [];
      if (todayMessages.length > 0) {
        todayMessages.sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime());
        
        this.threads.push({
          _id: todayThreadId,
          name: "Today's Conversation",
          usecase_name: 'Recent Chats',
          createdAt: Date.now()
        });
        this.threadMessages[todayThreadId] = todayMessages;
      }

      const otherThreads = Object.values(threadsByDate).map((threadData: any) => {
        threadData.messages.sort((a:any, b:any) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime());
        this.threadMessages[threadData._id] = threadData.messages;
        return {
          _id: threadData._id,
          name: threadData.name,
          usecase_name: threadData.usecase_name,
          createdAt: threadData.createdAt
        };
      });

      this.threads = this.threads.concat(otherThreads);

      this.groupThreadsByDate();

      if (this.threads.length > 0) {
        this.selectThread(this.threads[0]);
      } else {
        this.newThread();
      }

            this.scrollToBottom();
  }

  ngAfterViewChecked() {
    if (this.messages.length !== this.messagesLength) {
      this.scrollToBottom();
      this.messagesLength = this.messages.length;
    }
  }


  ngOnDestroy() {
    // if (this.observer) {
    //   this.observer.disconnect();
    // }
  }

  onScroll(event: Event): void {
    const element = event.target as HTMLElement;
    const isNearBottom = element.scrollHeight - element.scrollTop - element.clientHeight < 50;
    this.shouldAutoScroll = isNearBottom;
  }

  scrollToBottom(): void {
    if (this.shouldAutoScroll) {
      try {
        this.chatContainer.nativeElement.scrollTop = this.chatContainer.nativeElement.scrollHeight;
      } catch (err) {
        console.error(err);
      }
    }
  }

  openDeleteModal(thread: any): void {
    // TODO: Implement modal without polarity
    console.log('Delete modal requested for thread:', thread);
    // const modalRef = this.modal.open(ModalTemplateComponent, {
    //   data: { type: 'Delete Thread', thread: thread, heading: 'Delete this Thread?' },
    //   closeOnBackdropClick: true, size: 'medium', panelClass: 'example-class', canClose: () => true
    // });

    // modalRef.afterClosed().subscribe((result: any) => {
    //   if (result?.type === 'delete') {
    //     this.deleteThread(result.threadId);
    //   }
    // });
  }

  openRenameUsecaseModal(thread: any): void {
    // TODO: Implement modal without polarity
    console.log('Rename modal requested for thread:', thread);
    // const modalRef = this.modal.open(ModalTemplateComponent, {
    //   data: { type: "Rename Thread", thread: thread, heading: 'Rename this Thread?' },
    //   closeOnBackdropClick: true, size: 'medium', panelClass: 'example-class', canClose: () => true
    // });

    // modalRef.afterClosed().subscribe((result: any) => {
    //   if (result?.type === 'rename') {
    //     this.updateThreadName(result.threadId, result.newName);
    //   }
    // });
  }

  createActionConfig(thread: any): any {
    return {
      id: 'action-menu', label: 'action menu', icon: 'dots-three', iconOnly: true,
      dropdownItems: [
        { label: 'Rename thread', value: 'edit', icon: 'pencil-simple', onTrigger: () => this.openRenameUsecaseModal(thread) },
        { label: 'Delete', value: 'delete', icon: 'trash-simple', destructive: true, onTrigger: () => this.openDeleteModal(thread) }
      ]
    };
  }

  groupThreadsByDate() {
    const today = new Date();
    const prior30Days = new Date(new Date().setDate(today.getDate() - 30));

    this.groupedThreads = { 'Today': [], 'Previous 30 days': [], 'Older': [] };

    this.threads.forEach((thread: any) => {
      this.actionConfigs[thread._id] = this.createActionConfig(thread);
      const threadDate = new Date(thread.createdAt);
      if (this.isSameDay(threadDate, today)) {
        this.groupedThreads['Today'].push(thread);
      } else if (threadDate >= prior30Days) {
        this.groupedThreads['Previous 30 days'].push(thread);
      } else {
        this.groupedThreads['Older'].push(thread);
      }
    });
  }

  isSameDay(d1: Date, d2: Date): boolean {
    return d1.getFullYear() === d2.getFullYear() && d1.getMonth() === d2.getMonth() && d1.getDate() === d2.getDate();
  }

  newThread() {
    this.isNewThread = true;
    this.messages = [];
    this.selectedThread = {};
    this.activeIndex = {};
    this.textareaValue = '';
  }

  selectThread(thread: any) {
    this.isNewThread = false;
    this.activeIndex = { [thread._id]: true };
    this.selectedThread = thread;
    this.previousMessagesLength = 0; // Reset tracking when switching threads
    this.messages = this.threadMessages[thread._id] || [];
    this.updateMessageTracking();
    this.shouldAutoScroll = true;
    this.cdRef.detectChanges();
    this.textareaValue = '';
  }

  onKeyDown(event: KeyboardEvent) {
    if (event.key === 'Enter' && !event.shiftKey) {
      event.preventDefault();
      this.sendMessage();
    }
  }

  autoResize(textarea: HTMLTextAreaElement) {
    textarea.style.height = 'auto';
    const newHeight = Math.max(textarea.scrollHeight, this.baseHeight);
    textarea.style.height = `${Math.min(newHeight, this.maxHeight)}px`;
  }
 
  sendMessage() {
    if (!this.textareaValue.trim()) return;

    this.loadingSend = true;
    this.shouldAutoScroll = true;
    const messageText = this.textareaValue.trim();

    const userMessage = {
      _id: 'msg_' + new Date().getTime(),
      createdAt: Date.now(),
      message: { metadata: { sender: 'USER' }, output: messageText, safeOutput: this.createSafeHtml(messageText) }
    };

    let currentThreadId = this.selectedThread._id;

    if (this.isNewThread) {
      const newThreadId = 'thread_' + new Date().getTime();
      const newThread = {
        _id: newThreadId,
        name: this.textareaValue.trim().substring(0, 30),
        usecase_name: 'New Conversation',
        createdAt: Date.now()
      };
      this.threads.unshift(newThread);
      this.groupThreadsByDate();
      this.threadMessages[newThreadId] = [];
      this.selectThread(newThread);
      this.isNewThread = false;
      currentThreadId = newThreadId;
    }

    // Defensive: Ensure threadMessages[currentThreadId] is initialized
    if (!this.threadMessages[currentThreadId]) {
      this.threadMessages[currentThreadId] = [];
    }
    this.threadMessages[currentThreadId].push(userMessage);

    const loadingMessageId = 'ai_loading_' + new Date().getTime();
    const loadingMessage = {
      _id: loadingMessageId,
      createdAt: Date.now(),
      message: { metadata: { sender: 'SYSTEM' }, output: '', safeOutput: this.createSafeHtml('') },
      isLoading: true
    };
    this.threadMessages[currentThreadId].push(loadingMessage);

    this.messages = [...this.threadMessages[currentThreadId]];
    this.updateMessageTracking();
    this.textareaValue = '';
    this.cdRef.detectChanges();

    const loadingIndex = this.threadMessages[currentThreadId].findIndex(m => m._id === loadingMessageId);
    let accumulatedResponse = '';
    let streamFailed = false;

    // The thread id doubles as the conversation id, so the backend can resolve a
    // follow-up question against the earlier turns of this same thread.
    this.chatService.sendMessageToNetquery(messageText, currentThreadId).subscribe({
      next: (chunk: any) => {
        this.zone.run(() => {
          if (loadingIndex === -1) return;

          let parsedData: any;
          try {
            parsedData = JSON.parse(chunk);
          } catch (error) {
            // This might be a non-json chunk or a status update we are ignoring for now
            console.log('Non-JSON chunk received:', chunk, error);
            return;
          }

          // The gateway reports failures (timeouts, upstream errors, missing synthesis)
          // as a data event on an otherwise successful stream, so rxjs never sees an
          // error. Dropping these is what produced a blank answer with no explanation.
          if (parsedData.error) {
            streamFailed = true;
            console.error('Query stream reported an error:', parsedData.error);
            this.renderAssistantMessage(
              currentThreadId,
              loadingIndex,
              `Sorry, this question could not be answered: ${parsedData.error}`,
              false
            );
            return;
          }

          if (parsedData.chunk) {
            accumulatedResponse += parsedData.chunk;
            this.renderAssistantMessage(currentThreadId, loadingIndex, accumulatedResponse, true);
            this.scrollToBottom();
          }
        });
      },
      error: (error: any) => {
        this.zone.run(() => {
          console.error('API call failed', error);
          if (loadingIndex !== -1) {
            const errorResponse = {
              _id: loadingMessageId,
              createdAt: Date.now(),
              message: { metadata: { sender: 'SYSTEM' }, output: 'Error connecting to the server.', safeOutput: this.createSafeHtml('Error connecting to the server.') },
              isLoading: false
            };
            this.threadMessages[currentThreadId][loadingIndex] = errorResponse;
            this.messages = [...this.threadMessages[currentThreadId]];
            this.updateMessageTracking();
          }
          this.loadingSend = false;
        });
      },
      complete: () => {
        this.zone.run(() => {
          if (loadingIndex !== -1) {
            // A stream can close cleanly having produced nothing at all. Leaving the
            // placeholder empty renders a blank bubble that looks like a silent failure,
            // so always say something.
            if (!streamFailed && !accumulatedResponse) {
              this.renderAssistantMessage(
                currentThreadId,
                loadingIndex,
                'No answer was returned for this question. Please try again.',
                false
              );
            } else {
              const finalMessage = {
                ...this.threadMessages[currentThreadId][loadingIndex],
                isLoading: false
              };
              this.threadMessages[currentThreadId][loadingIndex] = finalMessage;
              this.messages = [...this.threadMessages[currentThreadId]];
              this.updateMessageTracking();
              this.cdRef.detectChanges();
            }
          }
          this.loadingSend = false;
          this.scrollToBottom();
        });
      }
    });
  }
  /**
   * Replace the body of the in-flight assistant message and push it to the view.
   */
  private renderAssistantMessage(
    threadId: string,
    index: number,
    text: string,
    isLoading: boolean
  ): void {
    const existing = this.threadMessages[threadId]?.[index];
    if (!existing) return;

    this.threadMessages[threadId][index] = {
      ...existing,
      message: {
        ...existing.message,
        output: text,
        safeOutput: this.createSafeHtml(text)
      },
      isLoading
    };
    this.messages = [...this.threadMessages[threadId]];
    this.updateMessageTracking();
    this.cdRef.detectChanges();
  }

  private createSafeHtml(text: string): SafeHtml {
    if (!text) {
      return this.sanitizer.bypassSecurityTrustHtml('');
    }
    // Detect markdown (simple heuristic: headers, lists, code, etc.)
    const isMarkdown = /(^#|^>|^\*|^\-|^\d+\.)/m.test(text) || text.includes('```');
    let html: string;
    if (isMarkdown) {
      html = marked.parse(text) as string;
    } else {
      html = text.replace(/\n/g, '<br>');
    }
    return this.sanitizer.bypassSecurityTrustHtml(html);
  }

  downloadFile(filename: string, content: string) {
    // Decode base64 content
    const byteCharacters = atob(content);
    const byteNumbers = new Array(byteCharacters.length);
    for (let i = 0; i < byteCharacters.length; i++) {
      byteNumbers[i] = byteCharacters.charCodeAt(i);
    }
    const byteArray = new Uint8Array(byteNumbers);
    const blob = new Blob([byteArray], { type: 'application/octet-stream' });
    const url = window.URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    window.URL.revokeObjectURL(url);
  }


  async deleteThread(threadId: string) {
    console.log('Deleting thread:', threadId);
    // Placeholder for delete logic
  }

  async updateThreadName(threadId: string, threadName: string) {
    console.log('Updating thread:', threadId, 'to', threadName);
    // Placeholder for update logic
  }

  actionTriggered(event: { id: string }) {
    console.log('Action triggered:', event.id);
  }

  openFeedback(feedbackType: string, thread: any) {
    this.feedbackMessageId = thread._id;
    this.feedbackType = feedbackType;
  }

  closeFeedback() {
    this.feedbackMessageId = "";
    this.feedbackType = "";
  }

  submitFeedback(thread: any) { }

  editMessage(message: any) {
    this.textareaValue = message.message.output;
    const textarea = document.querySelector('textarea');
    if (textarea) {
      textarea.focus();
    }
  }

  copyToClipboard(text: string) {
    navigator.clipboard.writeText(text).then(
      () => console.log('Text copied to clipboard'),
      err => console.error('Failed to copy text: ', err)
    );
  }

  private createResponseMessage(item: any): any {
    let responseMessage;
    try {
      // It might be a stringified JSON with file info
      const parsedData = item['agent_response'] ? item['agent_response'] : JSON.parse(item['response_message']);
      if (parsedData && parsedData.filename && parsedData.content) {
        responseMessage = {
          _id: 'msg_' + item.id + '_r',
          createdAt: item.completion_timestamp,
          message: {
            metadata: { sender: 'SYSTEM', type: 'file' },
            output: parsedData['message'] || parsedData['filename'],
            content: parsedData['content'],
            filename: parsedData['filename'],
            filetype: parsedData['filetype'],
            safeOutput: this.createSafeHtml(item['response_message'] || parsedData['filename'])
          },
          isLoading: false
        };
      } else {
        // It's a JSON but not a file message, treat as plain text for history
        responseMessage = {
          _id: 'msg_' + item.id + '_r',
          createdAt: item.timestamp,
          message: {
            metadata: { sender: 'SYSTEM' },
            output: item.response_message,
            safeOutput: this.createSafeHtml(item.response_message)
          }
        };
      }
    } catch (error) {
      console.log('createResponseMessage Error: parsing response message as JSON:', error);
      // If parsing fails, it's just a regular string message
      responseMessage = {
        _id: 'msg_' + item.query_id + '_r',
        createdAt: item.timestamp,
        message: {
          metadata: { sender: 'SYSTEM' },
          output: item.response_data.synthesis || item['response_message'],
          safeOutput: this.createSafeHtml(item.response_data.synthesis || item['response_message'])
        }
      };
    }
    return responseMessage;
  }

  // Track by function for ngFor to improve performance
  trackByMessageId(index: number, message: any): any {
    return message._id || message.message?.id || index;
  }

  // Check if a message is new (recently added)
  isNewMessage(index: number): boolean {
    // Only consider last 2 messages as "new" to avoid animating all messages
    return index >= Math.max(0, this.messages.length - 2) && 
           index >= this.previousMessagesLength;
  }

  // Update message tracking when messages change
  private updateMessageTracking(): void {
    if (this.messages.length > this.previousMessagesLength) {
      this.previousMessagesLength = this.messages.length;
      this.newMessageTimestamp = Date.now();
      
      // Reset the "new" status after animation completes
      setTimeout(() => {
        this.previousMessagesLength = this.messages.length;
      }, 3000); // 3 seconds for animation to complete
    }
  }
}
