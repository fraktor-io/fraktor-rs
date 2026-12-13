//! #958 の executor_value.rs の 3 か所と同じ形。製品の実行コードが、試験だけが読む記録を呼ぶ。
pub struct Executor;

impl Executor {
    pub(crate) fn send_system_message(&self, target: &Target, message: Message) {
        #[cfg(all(test, feature = "std"))]
        if self.is_local(target) && target.has_mailbox() {
            tests::record_system_send(target, &message);
        }
        target.send(message);
    }

    fn stop(&self, target: &Target) {
        let Some(mailbox) = self.mailbox_of(target) else {
            if target.is_closed() {
                #[cfg(all(test, feature = "std"))]
                tests::record_system_send(target, &Message::Terminate);
                self.route(target);
            }
            return;
        };
        #[cfg(all(test, feature = "std"))]
        tests::record_system_send(target, &Message::Terminate);
        mailbox.send(Message::Terminate);
    }
}

#[cfg(test)]
#[path = "executor_record_test.rs"]
mod tests;
