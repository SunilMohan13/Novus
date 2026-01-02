import { Component, inject } from '@angular/core';

@Component({
  selector: 'modal',
  templateUrl: './modal.component.html',
  styleUrls: ['./modal.component.css'],
  standalone: false
})
export class ModalTemplateComponent {
  data: any = {};
  modal: any = {};
  thread: any = {};
  title: string = '';
  type: string = '';
  newThreadName: string = '';

  constructor() { }

  async ngOnInit() {
    console.log('Modal data:', this.data.thread);
    this.thread = this.data.thread || {};
    this.title = this.data.heading
    this.type = this.data.type;
    this.newThreadName = this.data.thread?.name
  }

  closeModal() {
    this.modal.close();
  }

  async updateThreadName() {
    this.modal.close({type: 'rename', threadId: this.thread._id, newName: this.newThreadName});
  }

  async deleteThread() {
    // Close and delete the thread
    this.modal.close({type: 'delete', threadId: this.thread._id});
  }
}
