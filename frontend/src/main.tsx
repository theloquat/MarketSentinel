import React from "react";
import ReactDOM from "react-dom/client";
import ContestLab from "./ContestLab";
import ContestSession from "./ContestSession";

class WorkbenchBoundary extends React.Component<
  React.PropsWithChildren,
  { failed: boolean }
> {
  state = { failed: false };

  static getDerivedStateFromError() {
    return { failed: true };
  }

  render() {
    if (this.state.failed) {
      return (
        <main className="lab-login">
          <p role="alert">工作台加载失败。</p>
          <button onClick={() => window.location.reload()}>重新加载</button>
        </main>
      );
    }
    return this.props.children;
  }
}

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <WorkbenchBoundary>
      <ContestSession>
        <ContestLab />
      </ContestSession>
    </WorkbenchBoundary>
  </React.StrictMode>,
);
